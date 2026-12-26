package mcp

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"time"

	"github.com/mark3labs/mcp-go/client"
	protocol "github.com/mark3labs/mcp-go/mcp"
	proxy "github.com/mark3labs/mcp-go/server"
	"github.com/mcpjungle/mcpjungle/internal/db"
	"github.com/mcpjungle/mcpjungle/internal/model"
	"github.com/mcpjungle/mcpjungle/pkg/apierrors"
	"github.com/mcpjungle/mcpjungle/pkg/types"
	"gorm.io/gorm"
)

const RegistrationDeadline = 45 * time.Second
const RegistrationResolveDeadline = 50 * time.Second
const registrationSessionClosed = "session_closed"

// RegistrationConflict is stable management API conflict metadata, without definition contents.
type RegistrationConflict struct{ Code string }

func (e *RegistrationConflict) Error() string { return e.Code }

func conflict(code string) error { return &RegistrationConflict{Code: code} }

type registrationWorker struct {
	cancel          context.CancelFunc
	done            chan struct{}
	definition      string
	cleanupErr      error
	holdsCreateSlot bool
}

type registrationCoordinator struct {
	gate         chan struct{}
	createSlot   chan struct{}
	workers      map[string]*registrationWorker
	deleting     map[string]bool
	enabled      bool
	storage      bool
	postgres     bool
	platform     string
	verifyWriter func(context.Context) error
	stopping     bool

	// Sessions proved closed in this process whose database update has yet to commit.
	closedForDelete map[string]bool
	// Names whose pending marker may remain after cancellation before Client.Close.
	closeNotStarted map[string]struct{}
}

func newRegistrationCoordinator(c *ServiceConfig) *registrationCoordinator {
	r := &registrationCoordinator{
		gate: make(chan struct{}, 1), createSlot: make(chan struct{}, 1),
		workers: map[string]*registrationWorker{}, deleting: map[string]bool{}, closedForDelete: map[string]bool{},
		closeNotStarted: map[string]struct{}{},
		platform:        runtime.GOOS,
	}
	r.gate <- struct{}{}
	r.createSlot <- struct{}{}
	r.storage = c.DB.Migrator().HasTable(&model.RegistrationLifecycle{})
	r.postgres = c.DB.Dialector.Name() == "postgres"
	r.verifyWriter = c.RegistrationWriterVerifier
	r.enabled = r.storage && registrationPlatformSupported(r.platform) && c.DB.Dialector.Name() == "sqlite" && r.verifyWriter != nil
	if r.enabled {
		filename, err := db.SQLiteMainFile(c.DB)
		r.enabled = err == nil && filename != ""
	}
	return r
}
func (r *registrationCoordinator) lock(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case <-r.gate:
		if err := ctx.Err(); err != nil {
			r.unlock()
			return err
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
func (r *registrationCoordinator) unlock() { r.gate <- struct{}{} }

func (r *registrationCoordinator) requireWriter(ctx context.Context) error {
	if !r.enabled {
		return fmt.Errorf("registration contract requires a guarded on-disk SQLite database: %w", apierrors.ErrInvalidInput)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return r.verifyWriter(ctx)
}

func (r *registrationCoordinator) canWriteLifecycle(managed bool) bool {
	// Managed failures require SQLite ownership. Legacy failures also persist on PostgreSQL
	// and platforms without writer guard support.
	return r.storage && (r.enabled || (!managed && (r.postgres || !registrationPlatformSupported(r.platform))))
}

func (m *MCPService) RegistrationContractAvailable() bool {
	r := m.registration
	if r == nil || !r.enabled {
		return false
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := r.lock(ctx); err != nil {
		return false
	}
	defer r.unlock()
	if r.stopping || r.requireWriter(ctx) != nil {
		return false
	}
	var count int64
	return m.db.WithContext(ctx).Model(&model.RegistrationLifecycle{}).Count(&count).Error == nil
}

func (m *MCPService) lifecycle(ctx context.Context, name string) (*model.RegistrationLifecycle, error) {
	var row model.RegistrationLifecycle
	err := m.db.WithContext(ctx).Where("name = ?", name).First(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &row, nil
}

func (m *MCPService) beginRegistration(ctx context.Context, name, definition string, managed bool) (context.Context, *registrationWorker, error) {
	ctx, cancel := context.WithTimeout(ctx, RegistrationDeadline)
	r := m.registration
	if err := r.lock(ctx); err != nil {
		cancel()
		return nil, nil, err
	}
	defer r.unlock()
	if r.stopping {
		cancel()
		return nil, nil, fmt.Errorf("gateway is shutting down")
	}
	if r.deleting[name] {
		cancel()
		return nil, nil, conflict("registration_inflight")
	}
	if managed || r.enabled {
		if err := r.requireWriter(ctx); err != nil {
			cancel()
			return nil, nil, err
		}
	}
	if r.storage {
		row, err := m.lifecycle(ctx, name)
		if err != nil {
			cancel()
			return nil, nil, err
		}
		if row != nil {
			cancel()
			if managed && !registrationDefinitionsEqual(row.Definition, definition) {
				return nil, nil, conflict("definition_mismatch")
			}
			if row.Fenced {
				return nil, nil, conflict("name_fenced")
			}
			return nil, nil, conflict("registration_inflight")
		}
	}
	if worker := r.workers[name]; worker != nil {
		cancel()
		if managed && !registrationDefinitionsEqual(worker.definition, definition) {
			return nil, nil, conflict("definition_mismatch")
		}
		return nil, nil, conflict("registration_inflight")
	}
	if managed {
		var count int64
		if err := m.db.WithContext(ctx).Unscoped().Model(&model.McpServer{}).Where("name = ?", name).Count(&count).Error; err != nil {
			cancel()
			return nil, nil, err
		}
		if count != 0 {
			cancel()
			return nil, nil, conflict("definition_mismatch")
		}
		row := model.RegistrationLifecycle{Name: name, Definition: registrationDefinitionFingerprint(definition), State: "reserved"}
		if err := m.db.WithContext(ctx).Create(&row).Error; err != nil {
			cancel()
			return nil, nil, err
		}
	}
	worker := &registrationWorker{cancel: cancel, done: make(chan struct{}), definition: definition}
	r.workers[name] = worker
	return ctx, worker, nil
}

func (m *MCPService) finishRegistration(name string, w *registrationWorker, managed bool, registrationErr error) {
	w.cancel()
	r := m.registration
	// Worker ownership ends only after client closure and durable failure handling.
	<-r.gate
	defer r.unlock()
	if r.canWriteLifecycle(managed) && ((managed && registrationErr != nil) || w.cleanupErr != nil) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		if persistErr := m.persistRegistrationFailure(ctx, name, w, managed); persistErr != nil {
			w.cleanupErr = errors.Join(w.cleanupErr, persistErr)
		}
		cancel()
	}
	if w.cleanupErr == nil {
		delete(r.workers, name)
	}
	if w.holdsCreateSlot {
		r.createSlot <- struct{}{}
		w.holdsCreateSlot = false
	}
	close(w.done)
}

func (m *MCPService) persistRegistrationFailure(ctx context.Context, name string, w *registrationWorker, managed bool) error {
	if r := m.registration; r.enabled {
		if err := r.requireWriter(ctx); err != nil {
			return err
		}
	}
	if !managed {
		row, err := m.lifecycle(ctx, name)
		if err != nil {
			return err
		}
		if row == nil {
			row = &model.RegistrationLifecycle{Name: name, Definition: registrationDefinitionFingerprint(w.definition), State: "reserved", Fenced: true, CleanupPending: true}
			var server model.McpServer
			if err = m.db.WithContext(ctx).Where("name = ?", name).First(&server).Error; err == nil {
				row.ServerID = server.ID
			} else if !errors.Is(err, gorm.ErrRecordNotFound) {
				return err
			}
			return m.db.WithContext(ctx).Create(row).Error
		}
	}
	return m.db.WithContext(ctx).Model(&model.RegistrationLifecycle{}).Where("name = ?", name).
		Updates(map[string]any{"fenced": true, "cleanup_pending": w.cleanupErr != nil}).Error
}

func (m *MCPService) RegisterManagedMcpServer(ctx context.Context, input *types.RegisterServerInput, s *model.McpServer) (resultErr error) {
	definition, err := NormalizeRegistration(input)
	if err != nil {
		return err
	}
	expected, err := model.NewStdioServer(input.Name, input.Description, input.Command, input.Args, input.Env, types.SessionMode(input.SessionMode))
	if err != nil {
		return err
	}
	if s.Name != expected.Name || s.Transport != expected.Transport || s.Description != expected.Description || s.SessionMode != expected.SessionMode || string(s.Config) != string(expected.Config) {
		return conflict("definition_mismatch")
	}
	ctx, worker, err := m.beginRegistration(ctx, s.Name, definition, true)
	if err != nil {
		return err
	}
	defer func() { m.finishRegistration(s.Name, worker, true, resultErr) }()
	if err = m.acquireCreateSlot(ctx, worker); err != nil {
		return err
	}
	c, err := runRegistrationStdioServer(ctx, s, m.mcpServerInitReqTimeoutSec)
	if err != nil {
		var cleanup *ConnectionCleanupError
		if errors.As(err, &cleanup) {
			worker.cleanupErr = cleanup
		}
		return err
	}
	closer, stopClose := closeOnContext(ctx, c)
	defer stopClose()
	tools, err := discoverManagedTools(ctx, c)
	closeErr := closer.close()
	if closeErr != nil {
		worker.cleanupErr = closeErr
		return fmt.Errorf("temporary client cleanup failed: %w", closeErr)
	}
	if err != nil {
		return err
	}
	if err = ctx.Err(); err != nil {
		return err
	}
	models := make([]model.Tool, 0, len(tools))
	published := make([]proxy.ServerTool, 0, len(tools))
	for _, definition := range tools {
		record, err := managedToolModel(definition.tool)
		if err != nil {
			return err
		}
		verified, err := convertToolModelToMcpObject(&record)
		if err != nil {
			return err
		}
		verified.Name = mergeServerToolNames(s.Name, record.Name)
		models = append(models, record)
		published = append(published, proxy.ServerTool{Tool: verified, Handler: m.MCPProxyToolCallHandler})
	}
	r := m.registration
	if err = r.lock(ctx); err != nil {
		return err
	}
	defer r.unlock()
	row, err := m.lifecycle(ctx, s.Name)
	if err != nil {
		return err
	}
	if row == nil || row.Fenced || r.stopping {
		return conflict("name_fenced")
	}
	if err = r.requireWriter(ctx); err != nil {
		return err
	}
	s.Enabled = true
	if err = m.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.Create(s).Error; err != nil {
			return err
		}
		for i := range models {
			models[i].ServerID = s.ID
			if err := tx.Create(&models[i]).Error; err != nil {
				return err
			}
		}
		result := tx.Model(&model.RegistrationLifecycle{}).Where("name = ? AND fenced = ?", s.Name, false).Updates(map[string]any{"server_id": s.ID, "state": "committed", "cleanup_pending": false})
		if result.Error != nil {
			return result.Error
		}
		if result.RowsAffected != 1 {
			return conflict("name_fenced")
		}
		return nil
	}); err != nil {
		return err
	}
	m.mcpProxyServer.AddTools(published...)
	for _, tool := range published {
		m.addToolInstance(tool.Tool)
	}
	if err = r.requireWriter(ctx); err == nil {
		updated := m.db.WithContext(ctx).Model(&model.RegistrationLifecycle{}).Where("name = ? AND fenced = ? AND state = ? AND server_id = ?", s.Name, false, "committed", s.ID).Update("state", "ready")
		err = updated.Error
		if err == nil && updated.RowsAffected != 1 {
			err = conflict("name_fenced")
		}
	}
	if err != nil {
		names := make([]string, len(published))
		for i, t := range published {
			names[i] = t.Tool.Name
		}
		m.mcpProxyServer.DeleteTools(names...)
		m.deleteToolInstances(names...)
		return err
	}
	for _, tool := range published {
		m.notifyToolAddition(tool.Tool.Name)
	}
	m.mcpProxyServer.SendNotificationToAllClients(protocol.MethodNotificationToolsListChanged, nil)
	return ctx.Err()
}

func discoverManagedTools(ctx context.Context, c *client.Client) ([]registrationToolDefinition, error) {
	caps := c.GetServerCapabilities()
	if caps.Tools == nil || caps.Tasks != nil || caps.Sampling != nil || caps.Elicitation != nil || caps.Roots != nil || caps.Completions != nil {
		return nil, fmt.Errorf("registration contract requires tools-only capabilities: %w", apierrors.ErrInvalidInput)
	}
	if caps.Resources != nil {
		if caps.Resources.Subscribe || caps.Resources.ListChanged {
			return nil, fmt.Errorf("registration contract does not support active resources: %w", apierrors.ErrInvalidInput)
		}
		if err := requireInactiveInventory(ctx, c, "resources/list", "resources"); err != nil {
			return nil, err
		}
		if err := requireInactiveInventory(ctx, c, "resources/templates/list", "resourceTemplates"); err != nil {
			return nil, err
		}
	}
	if caps.Prompts != nil {
		if caps.Prompts.ListChanged {
			return nil, fmt.Errorf("registration contract does not support active prompts: %w", apierrors.ErrInvalidInput)
		}
		if err := requireInactiveInventory(ctx, c, "prompts/list", "prompts"); err != nil {
			return nil, err
		}
	}
	return listRegistrationToolDefinitions(ctx, c)
}

func (m *MCPService) ResolveRegistration(ctx context.Context, name string, input *types.RegisterServerInput) (string, error) {
	if input == nil || input.Name != name {
		return "", conflict("definition_mismatch")
	}
	definition, err := NormalizeRegistration(input)
	if err != nil {
		return "", err
	}
	ctx, cancel := context.WithTimeout(ctx, RegistrationResolveDeadline)
	defer cancel()
	w, err := m.fenceRegistration(ctx, name, definition)
	if err != nil {
		return "", err
	}
	if w != nil {
		select {
		case <-w.done:
		case <-ctx.Done():
			return "", ctx.Err()
		}
		if w.cleanupErr != nil {
			return "", fmt.Errorf("registration cleanup pending: %w", w.cleanupErr)
		}
	}
	r := m.registration
	if err = r.lock(ctx); err != nil {
		return "", err
	}
	defer r.unlock()
	row, err := m.lifecycle(ctx, name)
	if err != nil {
		return "", err
	}
	if row == nil || !row.Fenced {
		return "", conflict("cleanup_pending")
	}
	if err = m.closeFencedRegistrationSession(ctx, row, false); err != nil {
		return "", err
	}
	var s model.McpServer
	err = m.db.WithContext(ctx).Where("name = ?", name).First(&s).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return "absent", ctx.Err()
	}
	if err != nil {
		return "", err
	}
	if row.ServerID != s.ID {
		return "", conflict("definition_mismatch")
	}
	actual, err := registrationDefinitionFromServer(&s)
	if err != nil || !registrationDefinitionsEqual(actual, definition) {
		return "", conflict("definition_mismatch")
	}
	return "present", ctx.Err()
}

func registrationDefinitionFromServer(s *model.McpServer) (string, error) {
	conf, err := s.GetStdioConfig()
	if err != nil {
		return "", err
	}
	return NormalizeRegistration(&types.RegisterServerInput{Name: s.Name, Transport: string(s.Transport), Command: conf.Command, Args: conf.Args, Env: conf.Env, SessionMode: string(s.SessionMode), Description: s.Description})
}

func (m *MCPService) fenceRegistration(ctx context.Context, name, definition string) (*registrationWorker, error) {
	r := m.registration
	if err := r.lock(ctx); err != nil {
		return nil, err
	}
	defer r.unlock()
	if err := r.requireWriter(ctx); err != nil {
		return nil, err
	}
	row, err := m.lifecycle(ctx, name)
	if err != nil {
		return nil, err
	}
	if row != nil && definition != "" && !registrationDefinitionsEqual(row.Definition, definition) {
		return nil, conflict("definition_mismatch")
	}
	w := r.workers[name]
	_, closeNotStarted := r.closeNotStarted[name]
	if row != nil && row.CleanupPending && !registrationDBCleanupOnly(row) && !closeNotStarted {
		if _, closed := r.closedForDelete[name]; !closed {
			if w != nil {
				return w, nil
			}
			return nil, conflict("cleanup_pending")
		}
	}
	if row != nil && row.ServerID != 0 && definition != "" {
		var current model.McpServer
		if err = m.db.WithContext(ctx).First(&current, row.ServerID).Error; err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, err
		}
		if err == nil {
			actual, definitionErr := registrationDefinitionFromServer(&current)
			if current.Name != name || definitionErr != nil || !registrationDefinitionsEqual(actual, definition) {
				return nil, conflict("definition_mismatch")
			}
		}
	}
	if w != nil && definition != "" && w.definition != "" && !registrationDefinitionsEqual(w.definition, definition) {
		return nil, conflict("definition_mismatch")
	}
	if row == nil {
		row = &model.RegistrationLifecycle{Name: name, Definition: definition, State: "reserved", Fenced: true}
		var s model.McpServer
		err = m.db.WithContext(ctx).Where("name = ?", name).First(&s).Error
		if err == nil {
			actual, defErr := registrationDefinitionFromServer(&s)
			if definition != "" && (defErr != nil || !registrationDefinitionsEqual(actual, definition)) {
				return nil, conflict("definition_mismatch")
			}
			row.ServerID = s.ID
			row.State = "ready"
			if definition == "" {
				row.Definition = actual
			}
		} else if !errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, err
		}
		row.Definition = registrationDefinitionFingerprint(row.Definition)
		if err = m.db.WithContext(ctx).Create(row).Error; err != nil {
			return nil, err
		}
	}
	if err := m.fenceRegistrationRow(ctx, row, w); err != nil {
		return nil, err
	}
	return w, nil
}

// The registration gate protects the durable fence and catalog removal.
func (m *MCPService) fenceRegistrationRow(ctx context.Context, row *model.RegistrationLifecycle, w *registrationWorker) error {
	if fingerprint := registrationDefinitionFingerprint(row.Definition); !row.Fenced || fingerprint != row.Definition {
		if err := m.updateRegistrationLifecycle(ctx, row, map[string]any{"fenced": true, "definition": fingerprint}); err != nil {
			return err
		}
	}
	if w != nil {
		w.cancel()
	}
	// Group catalogs consume deletion callbacks, while global listing also has a readiness filter.
	if row.ServerID != 0 {
		var tools []model.Tool
		if err := m.db.WithContext(ctx).Where("server_id = ?", row.ServerID).Find(&tools).Error; err != nil {
			return err
		}
		names := make([]string, len(tools))
		for i, tool := range tools {
			names[i] = mergeServerToolNames(row.Name, tool.Name)
		}
		m.mcpProxyServer.DeleteTools(names...)
		m.deleteToolInstances(names...)
		m.notifyToolDeletion(names...)
	}
	return nil
}

func (m *MCPService) DeregisterMcpServerContext(ctx context.Context, name string) error {
	if err := validateServerName(name); err != nil {
		return err
	}
	if m.registration == nil {
		return m.deregisterLegacyMcpServer(name)
	}
	if !m.registration.storage {
		return m.deregisterLegacyCoordinated(ctx, name)
	}
	row, err := m.lifecycle(ctx, name)
	if err != nil {
		return err
	}
	if row == nil {
		return m.deregisterLegacyCoordinated(ctx, name)
	}
	ctx, cancel := context.WithTimeout(ctx, RegistrationResolveDeadline)
	defer cancel()
	w, err := m.fenceRegistration(ctx, name, "")
	if err != nil {
		return err
	}
	if w != nil {
		select {
		case <-w.done:
		case <-ctx.Done():
			return ctx.Err()
		}
		if w.cleanupErr != nil {
			return w.cleanupErr
		}
	}
	r := m.registration
	if err = r.lock(ctx); err != nil {
		return err
	}
	defer r.unlock()
	row, err = m.lifecycle(ctx, name)
	if err != nil {
		return err
	}
	return m.deleteFencedRegistration(ctx, row)
}

func registrationDBCleanupOnly(row *model.RegistrationLifecycle) bool {
	// Older versions recorded cleanup_failed after the session closed and row removal failed.
	return row.Fenced && (row.State == registrationSessionClosed || row.State == "cleanup_failed")
}

func registrationRetired(row *model.RegistrationLifecycle) bool {
	return row.State == "retired" && row.Fenced && !row.CleanupPending && row.ServerID == 0
}

func (m *MCPService) deleteFencedRegistration(ctx context.Context, row *model.RegistrationLifecycle) error {
	if err := m.registration.requireWriter(ctx); err != nil {
		return err
	}
	if row == nil || !row.Fenced {
		return conflict("cleanup_pending")
	}
	wasPending := row.CleanupPending && registrationDBCleanupOnly(row)
	if err := m.closeFencedRegistrationSession(ctx, row, true); err != nil {
		return err
	}
	err := m.removeManagedRows(ctx, row)
	if err == nil || registrationRetired(row) {
		return err
	}
	updates := map[string]any{"state": "cleanup_failed"}
	if err == ctx.Err() {
		if wasPending {
			return err
		}
		// A canceled attempt leaves the close proof available to Resolve or DELETE.
		updates = map[string]any{"cleanup_pending": false}
	}
	recordCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if persistErr := m.updateRegistrationLifecycle(recordCtx, row, updates); persistErr != nil {
		return errors.Join(err, persistErr)
	}
	return err
}

func (m *MCPService) updateRegistrationLifecycle(ctx context.Context, row *model.RegistrationLifecycle, updates map[string]any) error {
	if err := m.registration.requireWriter(ctx); err != nil {
		return err
	}
	return m.db.WithContext(ctx).Model(row).Updates(updates).Error
}

func (m *MCPService) restoreUnstartedRegistrationClose(ctx context.Context, row *model.RegistrationLifecycle) error {
	r := m.registration
	if _, ok := r.closeNotStarted[row.Name]; !ok {
		return nil
	}
	if row.CleanupPending {
		if err := m.updateRegistrationLifecycle(ctx, row, map[string]any{"cleanup_pending": false}); err != nil {
			return fmt.Errorf("restore registration cleanup retry: %w", err)
		}
	}
	delete(r.closeNotStarted, row.Name)
	return nil
}

// The registration gate is held for the close and both durable transitions.
func (m *MCPService) closeFencedRegistrationSession(ctx context.Context, row *model.RegistrationLifecycle, deleting bool) error {
	if err := m.restoreUnstartedRegistrationClose(ctx, row); err != nil {
		return err
	}
	if registrationRetired(row) {
		return nil
	}
	if registrationDBCleanupOnly(row) {
		if deleting && !row.CleanupPending {
			return m.updateRegistrationLifecycle(ctx, row, map[string]any{"cleanup_pending": true})
		}
		if !deleting && row.CleanupPending {
			return conflict("cleanup_pending")
		}
		return nil
	}
	r := m.registration
	closedForDelete, closed := r.closedForDelete[row.Name]
	if row.CleanupPending && (!closed || (!deleting && closedForDelete)) {
		return conflict("cleanup_pending")
	}
	if !closed {
		// A restart during the close must preserve the fence until there is durable proof.
		if err := m.updateRegistrationLifecycle(ctx, row, map[string]any{"cleanup_pending": true}); err != nil {
			return err
		}
		if err := m.closeRegistrationSession(ctx, row.Name); err != nil {
			var closeErr *registrationSessionCloseError
			if errors.As(err, &closeErr) {
				m.retainCleanupFailure(row.Name, err)
			} else if err == ctx.Err() {
				// An unwrapped context error is returned before Client.Close is called.
				r.closeNotStarted[row.Name] = struct{}{}
				recordCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				if restoreErr := m.restoreUnstartedRegistrationClose(recordCtx, row); restoreErr != nil {
					return errors.Join(err, restoreErr)
				}
			}
			return err
		}
		r.closedForDelete[row.Name] = deleting
	}
	// Record closure before attempting row removal, so a rolled-back delete can be retried after restart.
	updates := map[string]any{"cleanup_pending": deleting}
	if deleting {
		updates["state"] = registrationSessionClosed
		r.closedForDelete[row.Name] = true
	}
	recordCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := m.updateRegistrationLifecycle(recordCtx, row, updates); err != nil {
		return fmt.Errorf("record registration session closure: %w", err)
	}
	delete(r.closedForDelete, row.Name)
	return nil
}

func (m *MCPService) removeManagedRows(ctx context.Context, row *model.RegistrationLifecycle) error {
	if err := m.registration.requireWriter(ctx); err != nil {
		return err
	}
	var tools []model.Tool
	var prompts []model.Prompt
	var resources []model.Resource
	if row.ServerID != 0 {
		if err := m.db.WithContext(ctx).Unscoped().Where("server_id = ?", row.ServerID).Find(&tools).Error; err != nil {
			return err
		}
		if err := m.db.WithContext(ctx).Unscoped().Where("server_id = ?", row.ServerID).Find(&prompts).Error; err != nil {
			return err
		}
		if err := m.db.WithContext(ctx).Unscoped().Where("server_id = ?", row.ServerID).Find(&resources).Error; err != nil {
			return err
		}
	}
	if err := m.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var named model.McpServer
		namedErr := tx.Unscoped().Where("name = ?", row.Name).First(&named).Error
		if namedErr != nil && !errors.Is(namedErr, gorm.ErrRecordNotFound) {
			return namedErr
		}
		if namedErr == nil && named.ID != row.ServerID {
			return conflict("definition_mismatch")
		}
		if row.ServerID != 0 {
			var stored model.McpServer
			err := tx.Unscoped().First(&stored, row.ServerID).Error
			if err == nil && stored.Name != row.Name {
				return conflict("definition_mismatch")
			}
			if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
				return err
			}
			for _, entity := range []any{&model.Tool{}, &model.Prompt{}, &model.Resource{}} {
				if err := tx.Unscoped().Where("server_id = ?", row.ServerID).Delete(entity).Error; err != nil {
					return err
				}
			}
			if err := tx.Unscoped().Where("id = ? AND name = ?", row.ServerID, row.Name).Delete(&model.McpServer{}).Error; err != nil {
				return err
			}
		}
		for _, entity := range []any{&model.UpstreamOAuthToken{}, &model.UpstreamOAuthPendingSession{}} {
			if err := tx.Unscoped().Where("server_name = ?", row.Name).Delete(entity).Error; err != nil {
				return err
			}
		}
		return tx.Model(&model.RegistrationLifecycle{}).Where("name = ?", row.Name).Updates(map[string]any{
			"server_id": 0, "state": "retired", "fenced": true, "cleanup_pending": false,
			"definition": registrationDefinitionFingerprint(row.Definition),
		}).Error
	}); err != nil {
		return err
	}
	names := make([]string, len(tools))
	for i, t := range tools {
		names[i] = mergeServerToolNames(row.Name, t.Name)
	}
	m.mcpProxyServer.DeleteTools(names...)
	m.deleteToolInstances(names...)
	m.notifyToolDeletion(names...)
	promptNames := make([]string, len(prompts))
	for i, p := range prompts {
		promptNames[i] = mergeServerPromptNames(row.Name, p.Name)
	}
	m.mcpProxyServer.DeletePrompts(promptNames...)
	uris := make([]string, len(resources))
	for i, r := range resources {
		uris[i] = r.URI
	}
	m.mcpProxyServer.DeleteResources(uris...)
	return nil
}

type registrationSessionCloseError struct{ err error }

func (e *registrationSessionCloseError) Error() string { return e.err.Error() }
func (e *registrationSessionCloseError) Unwrap() error { return e.err }

func (m *MCPService) closeRegistrationSession(ctx context.Context, name string) error {
	err := m.sessionManager.closeSession(ctx, name, nil)
	var cleanupErr *ConnectionCleanupError
	if !errors.As(err, &cleanupErr) {
		return err
	}
	pending, ok := cleanupErr.Err.(*pendingSessionClose)
	if !ok {
		return &registrationSessionCloseError{err: cleanupErr.Err}
	}

	pendingErr := fmt.Errorf("registration session close still pending: %w", pending.cause)
	r := m.registration
	if r == nil || r.workers[name] != nil {
		return pendingErr
	}
	// The caller holds the registration gate. Transfer the retirement to a
	// worker that remains visible to retries and shutdown after cancellation.
	if r.storage {
		recordCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		err := m.db.WithContext(recordCtx).Model(&model.RegistrationLifecycle{}).
			Where("name = ? AND fenced = ?", name, true).Update("cleanup_pending", true).Error
		cancel()
		if err != nil {
			pendingErr = errors.Join(pendingErr, fmt.Errorf("persist pending registration close: %w", err))
		}
	}
	retryCh := make(chan struct{}, 1)
	w := &registrationWorker{
		cancel: func() {
			select {
			case retryCh <- struct{}{}:
			default:
			}
		},
		done: make(chan struct{}),
	}
	r.workers[name] = w
	go func() {
		err := pending.transition.waitForClose(context.Background())
		<-r.gate
		defer r.unlock()
		defer close(w.done)
		if err != nil {
			var cleanupErr *ConnectionCleanupError
			if errors.As(err, &cleanupErr) {
				err = cleanupErr.Err
			}
			w.cleanupErr = &registrationSessionCloseError{err: err}
			return
		}
		if r.workers[name] != w {
			return
		}
		if r.storage {
			for delay := 50 * time.Millisecond; ; delay = min(2*delay, 500*time.Millisecond) {
				recordCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				dbErr := m.db.WithContext(recordCtx).Model(&model.RegistrationLifecycle{}).
					Where("name = ? AND fenced = ? AND cleanup_pending = ? AND state <> ?", name, true, true, "cleanup_failed").
					Update("cleanup_pending", false).Error
				cancel()
				if dbErr == nil {
					break
				}
				if r.stopping {
					w.cleanupErr = dbErr
					return
				}

				// Let retries and shutdown acquire the gate and wake this worker.
				r.unlock()
				timer := time.NewTimer(delay)
				select {
				case <-retryCh:
				case <-timer.C:
				}
				timer.Stop()
				<-r.gate
				if r.workers[name] != w {
					return
				}
			}
		}
		delete(r.workers, name)
	}()
	return pendingErr
}

func (m *MCPService) ShutdownRegistrations(ctx context.Context) error {
	r := m.registration
	if r == nil {
		return nil
	}
	if err := r.lock(ctx); err != nil {
		return err
	}
	r.stopping = true
	workers := make([]*registrationWorker, 0, len(r.workers))
	for _, w := range r.workers {
		w.cancel()
		workers = append(workers, w)
	}
	r.unlock()
	for _, w := range workers {
		select {
		case <-w.done:
		case <-ctx.Done():
			return ctx.Err()
		}
		if w.cleanupErr != nil {
			return w.cleanupErr
		}
	}
	return nil
}

func (m *MCPService) reconcileRegistrations() error {
	if !m.registration.storage {
		return nil
	}
	// Install readiness filtering even when lifecycle storage can only be read.
	proxy.WithToolFilter(m.registrationToolFilter)(m.mcpProxyServer)
	if !m.registration.enabled {
		return nil
	}
	var rows []model.RegistrationLifecycle
	if err := m.db.Find(&rows).Error; err != nil {
		return err
	}
	for i := range rows {
		row := &rows[i]
		if registrationRetired(row) {
			if fingerprint := registrationDefinitionFingerprint(row.Definition); fingerprint != row.Definition {
				if err := m.updateRegistrationLifecycle(context.Background(), row, map[string]any{"definition": fingerprint}); err != nil {
					return err
				}
			}
			continue
		}
		// Pending cleanup is classified by the persisted close state when DELETE is retried.
		if row.CleanupPending || registrationDBCleanupOnly(row) || (row.State == "ready" && row.Fenced) {
			continue
		}
		if row.State == "ready" {
			var s model.McpServer
			if err := m.db.First(&s, row.ServerID).Error; err != nil {
				return err
			}
			definition, err := registrationDefinitionFromServer(&s)
			if err != nil || s.Name != row.Name || !registrationDefinitionsEqual(row.Definition, definition) {
				return conflict("definition_mismatch")
			}
			continue
		}
		if err := m.removeManagedRows(context.Background(), row); err != nil {
			return err
		}
	}
	return nil
}

func (m *MCPService) withRegistrationPublication(ctx context.Context, name string, publish func() error) error {
	if m.registration == nil {
		if err := ctx.Err(); err != nil {
			return err
		}
		return publish()
	}
	r := m.registration
	if err := r.lock(ctx); err != nil {
		return err
	}
	defer r.unlock()
	if r.stopping {
		return fmt.Errorf("gateway is shutting down")
	}
	if r.deleting[name] {
		return conflict("name_fenced")
	}
	if r.storage {
		row, err := m.lifecycle(ctx, name)
		if err != nil {
			return err
		}
		if row != nil && (row.Fenced || row.CleanupPending) {
			return conflict("name_fenced")
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if r.enabled {
		if err := r.requireWriter(ctx); err != nil {
			return err
		}
	}
	return publish()
}

// The one gateway-owned create slot covers legacy and negotiated creation, but never resolve/delete.
func (m *MCPService) acquireCreateSlot(ctx context.Context, w *registrationWorker) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-m.registration.createSlot:
		if err := ctx.Err(); err != nil {
			m.registration.createSlot <- struct{}{}
			return err
		}
		w.holdsCreateSlot = true
		return nil
	}
}

// A failed close cannot be reclassified by an idempotent second Close returning nil.
func (m *MCPService) retainCleanupFailure(name string, err error) {
	w := &registrationWorker{cancel: func() {}, done: make(chan struct{}), cleanupErr: err}
	close(w.done)
	m.registration.workers[name] = w
}
func (m *MCPService) deregisterLegacyCoordinated(ctx context.Context, name string) error {
	ctx, cancel := context.WithTimeout(ctx, RegistrationResolveDeadline)
	defer cancel()
	r := m.registration
	if err := r.lock(ctx); err != nil {
		return err
	}
	if r.deleting[name] {
		r.unlock()
		return conflict("registration_inflight")
	}
	r.deleting[name] = true
	worker := r.workers[name]
	if worker != nil {
		worker.cancel()
	}
	r.unlock()
	defer func() { <-r.gate; delete(r.deleting, name); r.unlock() }()
	if worker != nil {
		select {
		case <-worker.done:
		case <-ctx.Done():
			return ctx.Err()
		}
		if worker.cleanupErr != nil {
			return worker.cleanupErr
		}
	}
	if err := r.lock(ctx); err != nil {
		return err
	}
	defer r.unlock()
	if r.storage {
		row, err := m.lifecycle(ctx, name)
		if err != nil {
			return err
		}
		if row != nil {
			// A canceled worker can fence a published row without removing its tools.
			if !row.CleanupPending && (!row.Fenced || row.ServerID != 0) {
				if err := m.fenceRegistrationRow(ctx, row, nil); err != nil {
					return err
				}
			}
			return m.deleteFencedRegistration(ctx, row)
		}
	}
	if r.enabled {
		if err := r.requireWriter(ctx); err != nil {
			return err
		}
	}
	err := m.deregisterLegacyMcpServer(name)
	if worker != nil && errors.Is(err, apierrors.ErrNotFound) {
		return nil
	}
	return err
}
