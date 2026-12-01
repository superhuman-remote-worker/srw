import { NgTemplateOutlet } from '@angular/common';
import { Component, DestroyRef, computed, inject } from '@angular/core';
import { FormsModule } from '@angular/forms';
import { RequestService } from '../../services/request.service';
import { LiveTailService } from '../../../core/services/live-tail.service';
import { TraceViewService } from '../../../core/services/trace-view.service';
import { LLMMessage } from '../../request.model';
import { AppSpinnerComponent } from '../../../ui/spinner';
import { AppButtonComponent } from '../../../ui/button';
import { AppIdComponent } from '../../../ui/id';

/**
 * Request Viewer component that displays LLM request/response conversations.
 * Shows messages in a messenger-style layout with role-based colors.
 */
@Component({
  selector: 'app-request-viewer',
  standalone: true,
  imports: [FormsModule, NgTemplateOutlet, AppSpinnerComponent, AppButtonComponent, AppIdComponent],
  template: `
    <div class="viewer-container">
      <!-- Search Bar -->
      <div class="search-bar">
        <input
          type="text"
          class="doc-id-input"
          placeholder="Enter document ID (24 hex chars or numeric id)..."
          [(ngModel)]="docIdInput"
          (keyup.enter)="onLoad()"
        />
        <app-button
          size="sm"
          [loading]="requestService.isLoading()"
          (clicked)="onLoad()"
        >
          Load
        </app-button>
        <!-- One order for the workbench's lists (TraceViewService): newest
             first puts the response on top and the request's last message
             under it. -->
        <button
          type="button"
          class="sort-btn"
          (click)="view.toggleOrder()"
          [title]="view.order() === 'asc' ? oldestFirstHint : newestFirstHint"
        >
          {{ view.order() === 'asc' ? '↑ Oldest' : '↓ Newest' }}
        </button>
      </div>

      <!-- Error State -->
      @if (requestService.error()) {
        <div class="error-banner">
          {{ requestService.error() }}
        </div>
      }

      <!-- Loading State -->
      @if (requestService.isLoading()) {
        <div class="loading-overlay">
          <app-spinner size="lg" tone="accent" />
        </div>
      }

      <!-- Empty State -->
      @if (!requestService.isLoading() && !requestService.hasRequest() && !requestService.error()) {
        <div class="empty-state">
          <span class="empty-icon">&#x1F4AC;</span>
          <span>Enter a document ID to view the request</span>
          <span class="empty-hint">
            Click on a request ID in Agent Activity to auto-load
          </span>
        </div>
      }

      <!-- Request Content -->
      @if (requestService.hasRequest()) {
        <div class="content-area">
          <!-- Metadata Card -->
          <div class="metadata-card">
            <div class="metadata-row">
              <span class="meta-label">ID:</span>
              <app-id class="meta-value" [value]="requestService.request()!._id" [copyable]="true" />
            </div>
            @if (requestService.request()?.job_id; as jobId) {
              <div class="metadata-row">
                <span class="meta-label">Job:</span>
                <app-id class="meta-value" [value]="jobId" [copyable]="true" />
              </div>
            }
            <div class="metadata-row">
              <span class="meta-label">Model:</span>
              <span class="meta-value mono">{{ requestService.request()?.model }}</span>
            </div>
            <div class="metadata-row">
              <span class="meta-label">Iteration:</span>
              <span class="meta-value mono">{{ requestService.request()?.iteration ?? 'N/A' }}</span>
            </div>
            @if (requestService.request()?.latency_ms) {
              <div class="metadata-row">
                <span class="meta-label">Latency:</span>
                <span class="meta-value mono">{{ formatLatency(requestService.request()?.latency_ms!) }}</span>
              </div>
            }
            @if (requestService.tokenSummary()) {
              <div class="metadata-row">
                <span class="meta-label">Tokens:</span>
                <span class="meta-value mono">
                  {{ requestService.tokenSummary()?.prompt }} in /
                  {{ requestService.tokenSummary()?.completion }} out
                  @if (requestService.tokenSummary()?.reasoning) {
                    / {{ requestService.tokenSummary()?.reasoning }} reasoning
                  }
                  @if (requestService.tokenSummary()?.estimated) {
                    <span class="estimated-badge">(estimated)</span>
                  }
                </span>
              </div>
            }
            @if (requestService.request()?.response?.response_metadata; as meta) {
              @if (meta['finish_reason']) {
                <div class="metadata-row">
                  <span class="meta-label">Finish:</span>
                  <span class="meta-value mono">{{ meta['finish_reason'] }}</span>
                </div>
              }
              @if (meta['system_fingerprint']) {
                <div class="metadata-row">
                  <span class="meta-label">Fingerprint:</span>
                  <span class="meta-value mono">{{ meta['system_fingerprint'] }}</span>
                </div>
              }
            }
            @if (requestService.request()?.request?.model_kwargs; as kwargs) {
              <div class="metadata-row">
                <span class="meta-label">Params:</span>
                <span class="meta-value mono">{{ formatJson(kwargs) }}</span>
              </div>
            }
          </div>

          <!-- Tool Definitions Section (collapsible) -->
          @if (requestService.request()?.request?.tools; as tools) {
            <details class="tools-section">
              <summary class="section-header clickable">
                Tool Definitions ({{ tools.length }})
              </summary>
              <div class="tools-list">
                @for (tool of tools; track tool.function.name) {
                  <div class="tool-def-item">
                    <span class="tool-name">{{ tool.function.name }}</span>
                    <span class="tool-desc">{{ tool.function.description }}</span>
                  </div>
                }
              </div>
            </details>
          }

          @if (view.order() === 'desc') {
            <ng-container [ngTemplateOutlet]="response" />
          }

          <!-- Request Messages Section -->
          <div class="section-header">
            Request ({{ requestService.messageCount() }} messages)
          </div>
          <div class="messages-container">
            @for (item of messages(); track item.index) {
              @let msg = item.message;
              <div class="message-wrapper" [class]="'role-' + msg.role">
                <div class="message-bubble" [class]="'bubble-' + msg.role">
                  <div class="message-role">{{ getRoleLabel(msg.role) }}</div>
                  <div class="message-content">{{ msg.content }}</div>
                  @if (msg.tool_calls && msg.tool_calls.length > 0) {
                    <div class="tool-calls-section">
                      <div class="tool-calls-header">Tool Calls:</div>
                      @for (tc of msg.tool_calls; track tc.id) {
                        <div class="tool-call-item">
                          <span class="tool-name">{{ tc.name }}</span>
                          <pre class="tool-args">{{ formatJson(tc.args) }}</pre>
                        </div>
                      }
                    </div>
                  }
                  @if (msg.tool_call_id) {
                    <div class="tool-info">
                      <span class="tool-label">Tool:</span>
                      <span class="tool-value">{{ msg.name }}</span>
                    </div>
                  }
                </div>
              </div>
            }
          </div>

          @if (view.order() === 'asc') {
            <ng-container [ngTemplateOutlet]="response" />
          }
        </div>
      }
    </div>

    <ng-template #response>
      <!-- Response Section -->
      <div class="section-header">Response</div>
      <div class="messages-container">
        @if (requestService.request()?.response; as resp) {
          <div class="message-wrapper role-assistant">
            <div class="message-bubble bubble-assistant">
              <div class="message-role">{{ getRoleLabel(resp.role) }}</div>
              <div class="message-content">{{ resp.content }}</div>
              @if (resp.tool_calls && resp.tool_calls.length > 0) {
                <div class="tool-calls-section">
                  <div class="tool-calls-header">Tool Calls:</div>
                  @for (tc of resp.tool_calls; track tc.id) {
                    <div class="tool-call-item">
                      <span class="tool-name">{{ tc.name }}</span>
                      <pre class="tool-args">{{ formatJson(tc.args) }}</pre>
                    </div>
                  }
                </div>
              }
            </div>
          </div>
        }
      </div>

      <!-- Reasoning Section (Collapsible) -->
      @if (getReasoningContent()) {
        <details class="reasoning-section">
          <summary class="reasoning-header">
            Reasoning
            @if (requestService.tokenSummary()?.reasoning) {
              ({{ requestService.tokenSummary()?.reasoning }} tokens)
            }
          </summary>
          <div class="reasoning-content">
            {{ getReasoningContent() }}
          </div>
        </details>
      }
    </ng-template>
  `,
  styles: [
    `
      :host {
        display: block;
        height: 100%;
        overflow: hidden;
      }

      .viewer-container {
        display: flex;
        flex-direction: column;
        height: 100%;
        background: var(--panel-bg);
        position: relative;
      }

      /* Search Bar */
      .search-bar {
        display: flex;
        gap: 8px;
        padding: 8px;
        background: var(--surface-0);
        border-bottom: 1px solid var(--border-color);
        flex-shrink: 0;
      }

      /* min-width: 0 lets the field give up width in a narrow panel; without
         it the placeholder's intrinsic width pushed the Load button out of
         view. */
      .doc-id-input {
        flex: 1;
        min-width: 0;
        padding: 6px 10px;
        border: 1px solid var(--border-color);
        border-radius: var(--radius-control);
        background: var(--panel-bg);
        color: var(--text-primary);
        font-size: 12px;
        font-family: 'JetBrains Mono', monospace;
      }

      .doc-id-input:focus {
        outline: none;
        border-color: var(--accent-color);
      }

      .search-bar app-button {
        flex-shrink: 0;
      }

      /* The same button as Agent Activity's. */
      .sort-btn {
        flex-shrink: 0;
        padding: 5px 10px;
        border: 1px solid var(--border-color);
        border-radius: var(--radius-control);
        background: transparent;
        color: var(--text-secondary);
        font-size: 11px;
        font-family: inherit;
        cursor: pointer;
        transition: all 0.15s ease;
        white-space: nowrap;
      }

      .sort-btn:hover {
        background: var(--panel-bg);
        color: var(--text-primary);
      }

      /* Error Banner */
      .error-banner {
        padding: 8px 12px;
        background: color-mix(in srgb, var(--danger) 15%, transparent);
        border-bottom: 1px solid var(--danger);
        color: color-mix(in srgb, var(--danger) 60%, var(--text-primary));
        font-size: 12px;
      }

      /* Loading Overlay */
      .loading-overlay {
        position: absolute;
        top: 50px;
        left: 0;
        right: 0;
        bottom: 0;
        background: color-mix(in srgb, var(--panel-bg) 80%, transparent);
        display: flex;
        align-items: center;
        justify-content: center;
        z-index: 10;
      }

      /* Empty State */
      .empty-state {
        display: flex;
        flex-direction: column;
        align-items: center;
        justify-content: center;
        gap: 12px;
        padding: 40px;
        color: var(--text-muted);
        flex: 1;
        text-align: center;
      }

      .empty-icon {
        font-size: 48px;
        opacity: 0.5;
      }

      .empty-hint {
        font-size: 11px;
        font-family: 'JetBrains Mono', monospace;
        margin-top: 8px;
      }

      /* Content Area */
      .content-area {
        flex: 1;
        overflow: auto;
        padding: 12px;
      }

      /* Metadata Card */
      .metadata-card {
        background: var(--surface-0);
        border-radius: var(--radius-surface);
        padding: 12px;
        margin-bottom: 16px;
      }

      .metadata-row {
        display: flex;
        gap: 8px;
        margin-bottom: 4px;
        font-size: 12px;
      }

      .metadata-row:last-child {
        margin-bottom: 0;
      }

      .meta-label {
        color: var(--text-secondary);
        min-width: 60px;
        flex-shrink: 0;
      }

      .meta-value {
        color: var(--text-primary);
      }

      .meta-value.mono {
        font-family: 'JetBrains Mono', monospace;
      }

      .estimated-badge {
        color: var(--text-secondary);
        font-size: 10px;
        margin-left: 4px;
      }

      /* Section Headers */
      .section-header {
        font-size: 11px;
        font-weight: 600;
        text-transform: uppercase;
        letter-spacing: 0.06em;
        color: var(--text-muted);
        margin: 16px 0 8px 0;
        padding-bottom: 4px;
        border-bottom: 1px solid var(--border-color);
      }

      /* Messages Container */
      .messages-container {
        display: flex;
        flex-direction: column;
        gap: 8px;
      }

      /* Message Wrapper - controls alignment */
      .message-wrapper {
        display: flex;
      }

      .message-wrapper.role-system {
        justify-content: center;
      }

      .message-wrapper.role-human,
      .message-wrapper.role-user {
        justify-content: flex-end;
      }

      .message-wrapper.role-assistant {
        justify-content: flex-start;
      }

      .message-wrapper.role-tool {
        justify-content: flex-start;
      }

      /* Message Bubbles */
      .message-bubble {
        max-width: 85%;
        padding: 10px 14px;
        border-radius: var(--radius-lg);
        font-size: 13px;
        line-height: 1.5;
      }

      .bubble-system {
        background: color-mix(in srgb, var(--surface-1) 50%, transparent);
        color: var(--text-secondary);
        font-style: italic;
        text-align: left;
        max-width: 95%;
      }

      /* A bubble is the raised theme surface. Its role is the colour of the
         left rule and of the role label, not a tinted fill: a 20% lapis or
         violet fill turns grey on the light theme. */
      .bubble-human,
      .bubble-user,
      .bubble-assistant,
      .bubble-tool {
        --role: var(--text-muted);
        background: var(--surface-0);
        border: 1px solid var(--border-hairline);
        border-left: 3px solid var(--role);
        color: var(--text-primary);
      }

      .bubble-human,
      .bubble-user {
        --role: var(--success);
      }

      .bubble-assistant {
        --role: var(--cat-6);
      }

      .bubble-tool {
        --role: var(--cat-7);
        font-family: 'JetBrains Mono', monospace;
        font-size: 12px;
      }

      .message-role {
        font-size: 11px;
        font-weight: 600;
        text-transform: uppercase;
        letter-spacing: 0.06em;
        margin-bottom: 4px;
        color: var(--text-secondary);
      }

      /* The role colour as text, mixed toward the text colour so it passes
         4.5:1 on the surface in both themes. */
      .bubble-human .message-role,
      .bubble-user .message-role,
      .bubble-assistant .message-role,
      .bubble-tool .message-role {
        color: color-mix(in srgb, var(--role) 60%, var(--text-primary));
      }

      .message-content {
        white-space: pre-wrap;
        word-break: break-word;
      }

      /* Tool Calls Section */
      .tool-calls-section {
        margin-top: 10px;
        padding-top: 10px;
        border-top: 1px solid var(--border-color);
      }

      .tool-calls-header {
        font-size: 11px;
        font-weight: 600;
        text-transform: uppercase;
        letter-spacing: 0.06em;
        color: var(--text-secondary);
        margin-bottom: 8px;
      }

      .tool-call-item {
        margin-bottom: 8px;
      }

      .tool-call-item:last-child {
        margin-bottom: 0;
      }

      .tool-name {
        display: inline-block;
        padding: 2px 8px;
        background: color-mix(in srgb, var(--cat-2) 20%, transparent);
        border-radius: var(--radius-tag);
        font-family: 'JetBrains Mono', monospace;
        font-size: 11px;
        color: var(--text-primary);
        margin-bottom: 4px;
      }

      .tool-args {
        margin: 4px 0 0 0;
        padding: 8px;
        background: var(--surface-sunken);
        border: 1px solid var(--border-hairline);
        border-radius: var(--radius-tag);
        font-family: 'JetBrains Mono', monospace;
        font-size: 11px;
        color: var(--text-primary);
        overflow-x: auto;
        white-space: pre-wrap;
        word-break: break-all;
        max-height: 150px;
        overflow-y: auto;
      }

      .tool-info {
        margin-top: 6px;
        font-size: 11px;
      }

      .tool-label {
        color: var(--text-secondary);
      }

      .tool-value {
        font-family: 'JetBrains Mono', monospace;
        color: var(--text-primary);
      }

      /* Tool Definitions Section */
      .tools-section {
        margin-top: 8px;
        background: var(--surface-0);
        border-radius: var(--radius-surface);
        overflow: hidden;
      }

      .section-header.clickable {
        cursor: pointer;
        user-select: none;
        border-bottom: none;
        padding: 8px 12px;
        margin: 0;
      }

      .section-header.clickable:hover {
        background: var(--hover);
      }

      .tools-list {
        padding: 8px 12px;
        border-top: 1px solid var(--border-color);
        display: flex;
        flex-direction: column;
        gap: 6px;
      }

      .tool-def-item {
        display: flex;
        gap: 8px;
        align-items: baseline;
        font-size: 12px;
      }

      .tool-def-item .tool-name {
        flex-shrink: 0;
      }

      .tool-desc {
        color: var(--text-secondary);
        font-size: 11px;
        overflow: hidden;
        text-overflow: ellipsis;
        white-space: nowrap;
      }

      /* Reasoning Section */
      .reasoning-section {
        margin-top: 16px;
        background: var(--surface-0);
        border-radius: var(--radius-surface);
        overflow: hidden;
      }

      .reasoning-header {
        padding: 10px 14px;
        cursor: pointer;
        font-size: 12px;
        font-weight: 500;
        color: var(--text-secondary);
        user-select: none;
      }

      .reasoning-header:hover {
        background: var(--hover);
      }

      .reasoning-content {
        padding: 12px 14px;
        border-top: 1px solid var(--border-color);
        font-size: 12px;
        line-height: 1.6;
        color: var(--text-primary);
        white-space: pre-wrap;
        max-height: 400px;
        overflow-y: auto;
      }
    `,
  ],
})
export class RequestViewerComponent {
  readonly requestService = inject(RequestService);
  /** The reader's sort order, shared with Agent Activity and Chat History. */
  readonly view = inject(TraceViewService);
  docIdInput = '';

  readonly oldestFirstHint =
    "Oldest first: the request's messages in order, then the response. Click to show newest first";
  readonly newestFirstHint =
    "Newest first: the response, then the request's messages from the last one back. Click to show oldest first";

  /**
   * The request's messages in the reader's order. A request lists the whole
   * conversation the model was sent, oldest message first; what led to the
   * response is at its end, so newest first starts there.
   */
  readonly messages = computed(() => {
    const list = (this.requestService.request()?.request?.messages ?? []).map(
      (message, index) => ({ message, index }),
    );
    return this.view.order() === 'desc' ? list.reverse() : list;
  });

  constructor() {
    // The picker's refresh reads the shown request again. There is no live
    // tail here: a request is stored once, complete (RequestService.tail).
    inject(DestroyRef).onDestroy(inject(LiveTailService).attach(this.requestService));
  }

  onLoad(): void {
    this.requestService.loadRequest(this.docIdInput.trim());
  }

  getRoleLabel(role: string): string {
    const labels: Record<string, string> = {
      system: 'SYSTEM',
      human: 'USER',
      user: 'USER',
      assistant: 'ASSISTANT',
      tool: 'TOOL',
    };
    return labels[role] || role.toUpperCase();
  }

  formatLatency(ms: number): string {
    if (ms < 1000) {
      return `${ms}ms`;
    }
    return `${(ms / 1000).toFixed(1)}s`;
  }

  formatJson(obj: Record<string, unknown>): string {
    try {
      return JSON.stringify(obj, null, 2);
    } catch {
      return '[object]';
    }
  }

  getReasoningContent(): string | null {
    const response = this.requestService.request()?.response;
    return response?.additional_kwargs?.reasoning_content ?? null;
  }
}
