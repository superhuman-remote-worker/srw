import { Component, inject, OnInit, computed } from '@angular/core';
import { StateService } from '../../../core/services/state.service';
import { ColumnDef } from '../../../core/models/api.model';
import { AppSpinnerComponent } from '../../../ui/spinner';

/**
 * Database table viewer component.
 * Displays PostgreSQL tables with pagination.
 */
@Component({
  selector: 'app-db-table',
  standalone: true,
  imports: [AppSpinnerComponent],
  template: `
    <div class="db-table-container">
      <!-- Table Selector -->
      <div class="table-selector">
        @for (tableName of availableTables; track tableName) {
          <button
            class="table-tab"
            [class.active]="tableName === state.selectedTable()"
            (click)="state.selectTable(tableName)"
          >
            {{ tableName }}
            @if (getRowCount(tableName) !== null) {
              <span class="row-count">{{ getRowCount(tableName) }}</span>
            }
          </button>
        }
        <button class="refresh-btn" (click)="state.refresh()" [disabled]="state.isLoading()">
          &#x21bb;
        </button>
      </div>

      <!-- Loading Overlay -->
      @if (state.isLoading()) {
        <div class="loading-overlay">
          <app-spinner size="lg" tone="accent" />
        </div>
      }

      <!-- Error State -->
      @if (state.error()) {
        <div class="error-state">
          <span>{{ state.error() }}</span>
          <button (click)="state.refresh()">Retry</button>
        </div>
      }

      <!-- Empty State -->
      @if (!state.isLoading() && !state.error() && state.tableData().length === 0) {
        <div class="empty-state">
          <span class="empty-icon">&#x1F4C2;</span>
          <span>No data in {{ state.selectedTable() }}</span>
          <span class="empty-hint">Start the backend: uvicorn main:app --port 8085</span>
        </div>
      }

      <!-- Data Table -->
      @if (state.tableData().length > 0) {
        <div class="table-wrapper">
          <table class="data-table app-table">
            <thead>
              <tr>
                @for (col of state.columns(); track col.name) {
                  <th [class]="'col-' + col.type">{{ col.name }}</th>
                }
              </tr>
            </thead>
            <tbody>
              @for (row of state.tableData(); track $index) {
                <tr>
                  @for (col of state.columns(); track col.name) {
                    <td [class]="'col-' + col.type">
                      {{ formatCell(row[col.name], col) }}
                    </td>
                  }
                </tr>
              }
            </tbody>
          </table>
        </div>
      }

      <!-- Pagination -->
      @if (state.pagination().total > 0) {
        <div class="pagination">
          <span class="page-info">
            Showing {{ state.pageRange().start }}-{{ state.pageRange().end }}
            of {{ state.pageRange().total }}
          </span>
          <div class="page-controls">
            <button
              class="page-btn"
              (click)="state.firstPage()"
              [disabled]="!state.hasPreviousPage()"
              title="First page"
            >
              &lt;&lt;
            </button>
            <button
              class="page-btn"
              (click)="state.previousPage()"
              [disabled]="!state.hasPreviousPage()"
              title="Previous page"
            >
              &lt; Prev
            </button>
            <span class="page-number">
              Page {{ state.pagination().page }} of {{ state.totalPages() }}
            </span>
            <button
              class="page-btn"
              (click)="state.nextPage()"
              [disabled]="!state.hasNextPage()"
              title="Next page"
            >
              Next &gt;
            </button>
            <button
              class="page-btn"
              (click)="state.lastPage()"
              [disabled]="!state.hasNextPage()"
              title="Last page"
            >
              &gt;&gt;
            </button>
          </div>
        </div>
      }
    </div>
  `,
  styles: [
    `
      :host {
        display: block;
        height: 100%;
        overflow: hidden;
      }

      .db-table-container {
        display: flex;
        flex-direction: column;
        height: 100%;
        background: var(--panel-bg);
        position: relative;
      }

      /* Table Selector */
      .table-selector {
        display: flex;
        gap: 4px;
        padding: 8px;
        background: var(--surface-0);
        border-bottom: 1px solid var(--border-color);
        flex-shrink: 0;
      }

      .table-tab {
        display: flex;
        align-items: center;
        gap: 6px;
        padding: 6px 12px;
        border: none;
        border-radius: var(--radius-control);
        background: transparent;
        color: var(--text-secondary);
        font-size: 12px;
        font-family: inherit;
        cursor: pointer;
        transition: all 0.15s ease;
      }

      .table-tab:hover {
        background: var(--panel-header-bg);
        color: var(--text-primary);
      }

      .table-tab.active {
        background: var(--accent-color);
        color: var(--on-accent, var(--timeline-bg));
      }

      .row-count {
        font-size: 10px;
        padding: 2px 6px;
        border-radius: var(--radius-pill);
        background: var(--active);
      }

      .table-tab.active .row-count {
        background: transparent;
        box-shadow: inset 0 0 0 1px color-mix(in srgb, currentcolor 45%, transparent);
      }

      .refresh-btn {
        margin-left: auto;
        padding: 6px 10px;
        border: none;
        border-radius: var(--radius-control);
        background: transparent;
        color: var(--text-secondary);
        font-size: 14px;
        cursor: pointer;
        transition: all 0.15s ease;
      }

      .refresh-btn:hover:not(:disabled) {
        background: var(--panel-header-bg);
        color: var(--text-primary);
      }

      .refresh-btn:disabled {
        opacity: 0.5;
        cursor: not-allowed;
      }

      /* Loading Overlay */
      .loading-overlay {
        position: absolute;
        top: 48px;
        left: 0;
        right: 0;
        bottom: 0;
        background: color-mix(in srgb, var(--panel-bg) 80%, transparent);
        display: flex;
        align-items: center;
        justify-content: center;
        z-index: 10;
      }

      /* Error State */
      .error-state {
        display: flex;
        flex-direction: column;
        align-items: center;
        justify-content: center;
        gap: 12px;
        padding: 40px;
        color: color-mix(in srgb, var(--danger) 60%, var(--text-primary));
        flex: 1;
      }

      .error-state button {
        padding: 8px 16px;
        border: 1px solid var(--danger);
        border-radius: var(--radius-control);
        background: transparent;
        color: color-mix(in srgb, var(--danger) 60%, var(--text-primary));
        cursor: pointer;
      }

      .error-state button:hover {
        background: color-mix(in srgb, var(--danger) 10%, transparent);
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

      /* Table Wrapper */
      .table-wrapper {
        flex: 1;
        overflow: auto;
      }

      /* Data Table */
      .data-table th,
      .data-table td {
        color: var(--text-primary);
      }

      /* Column type styling */
      .col-string {
        font-family: inherit;
      }

      .col-number {
        font-family: 'JetBrains Mono', monospace;
        text-align: right;
      }

      .col-boolean {
        text-align: center;
      }

      .col-date {
        font-family: 'JetBrains Mono', monospace;
        color: var(--text-muted);
      }

      .col-json {
        font-family: 'JetBrains Mono', monospace;
        font-size: 11px;
        color: var(--success);
        max-width: 200px;
      }

      .col-binary {
        font-style: italic;
        color: var(--text-muted);
      }

      /* Pagination */
      .pagination {
        display: flex;
        align-items: center;
        justify-content: space-between;
        padding: 8px 12px;
        background: var(--surface-0);
        border-top: 1px solid var(--border-color);
        flex-shrink: 0;
      }

      .page-info {
        font-size: 12px;
        color: var(--text-muted);
      }

      .page-controls {
        display: flex;
        align-items: center;
        gap: 12px;
      }

      .page-btn {
        padding: 4px 12px;
        border: 1px solid var(--border-color);
        border-radius: var(--radius-control);
        background: transparent;
        color: var(--text-secondary);
        font-size: 12px;
        cursor: pointer;
        transition: all 0.15s ease;
      }

      .page-btn:hover:not(:disabled) {
        background: var(--panel-header-bg);
        color: var(--text-primary);
        border-color: var(--text-muted);
      }

      .page-btn:disabled {
        opacity: 0.4;
        cursor: not-allowed;
      }

      .page-number {
        font-size: 12px;
        color: var(--text-secondary);
      }
    `,
  ],
})
export class DbTableComponent implements OnInit {
  readonly state = inject(StateService);

  // Hardcoded table names - always show these tabs
  readonly availableTables = ['jobs', 'sources', 'citations'];

  ngOnInit(): void {
    this.state.loadTables();
    this.state.loadTableData();
  }

  /**
   * Get row count for a table from the loaded tables info.
   */
  getRowCount(tableName: string): number | null {
    const table = this.state.tables().find((t) => t.name === tableName);
    return table ? table.rowCount : null;
  }

  /**
   * Format a cell value based on column type.
   */
  formatCell(value: unknown, col: ColumnDef): string {
    if (value === null || value === undefined) {
      return '-';
    }

    switch (col.type) {
      case 'date':
        return this.formatDate(value);
      case 'json':
        return this.formatJson(value);
      case 'boolean':
        return value ? 'Yes' : 'No';
      case 'binary':
        return String(value);
      default:
        return this.truncate(String(value), 100);
    }
  }

  private formatDate(value: unknown): string {
    if (!value) return '-';
    const date = new Date(String(value));
    if (isNaN(date.getTime())) return String(value);
    return date.toLocaleString('en-GB', {
      year: 'numeric',
      month: '2-digit',
      day: '2-digit',
      hour: '2-digit',
      minute: '2-digit',
    });
  }

  private formatJson(value: unknown): string {
    if (typeof value === 'string') {
      return this.truncate(value, 50);
    }
    try {
      return this.truncate(JSON.stringify(value), 50);
    } catch {
      return '[object]';
    }
  }

  private truncate(str: string, maxLen: number): string {
    if (str.length <= maxLen) return str;
    return str.slice(0, maxLen - 3) + '...';
  }
}
