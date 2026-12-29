/** The framed blocks of a memory's page, shared by the text and its hosts. */
export const MEMORY_SECTION_STYLES = `
  .memory-section {
    background: var(--panel-bg);
    border: 1px solid var(--border-hairline);
    border-radius: var(--radius-surface);
    padding: 16px 20px;
  }

  .memory-section.danger {
    border-color: var(--danger-border, var(--border-hairline));
  }

  .section-head {
    display: flex;
    align-items: center;
    justify-content: space-between;
    flex-wrap: wrap;
    gap: 4px 12px;
    margin-bottom: 8px;
  }

  .section-title {
    margin: 0;
    font-size: 1.1rem;
  }

  .row-title {
    font-weight: 600;
  }

  .row-desc {
    color: var(--text-secondary);
    font-size: 0.9rem;
    margin: 4px 0 8px;
  }
`;
