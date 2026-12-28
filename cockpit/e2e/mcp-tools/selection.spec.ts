import {expect, test} from '@playwright/test';
import builtin from '../../src/app/core/models/fixtures/connector-drivers.json';
import managed from '../../src/app/core/models/fixtures/connector-drivers-managed.json';
import de from '../../src/assets/i18n/de-DE.json';
import en from '../../src/assets/i18n/en.json';

for (const type of ['mcp', 'gitea_mcp']) {
  test(type + ' draft, subset, empty selection and reset', async ({page}, testInfo) => {
    const labels = (testInfo.project.use.locale === 'de-DE' ? de : en).datasources;
    const tools = labels.form.tools;
    const isManaged = type === 'gitea_mcp';
    const rows: Record<string, unknown>[] = [];
    const writes: Record<string, unknown>[] = [];
    const errors: Error[] = [];
    page.on('pageerror', error => errors.push(error));
    await page.route(/\/api\/datasources(?:[/?]|$)/, async route => {
      const request = route.request();
      const path = new URL(request.url()).pathname;
      if (path.endsWith('/drivers')) {
        return route.fulfill({json: {...builtin, drivers: [...builtin.drivers, ...managed.drivers]}});
      }
      if (path.endsWith('/mcp-tools')) {
        expect(request.postDataJSON().type).toBe(type);
        return route.fulfill({json: {
          managed: isManaged, complete: true,
          tools: ['search', 'read.item', 'delete'].map(name => ({
            name, description: 'Tool <' + name + '>', effect: name === 'delete' ? 'external' : 'read',
            blocked: isManaged && name === 'delete',
          })),
        }});
      }
      if (path.endsWith('/catalog')) return route.fulfill({json: {items: rows, next_cursor: null}});
      if (['PUT', 'POST'].includes(request.method())) {
        const {credentials, ...data} = request.postDataJSON();
        writes.push(data);
        rows[0] = {
          id: '71aa1193-46f8-49b0-8aa4-1451e28fb945', created_by: '55555555-5555-4555-8555-555555555555',
          scope_mode: 'all', project_ids: [], policy_revision: 1, created_at: '2026-01-01', updated_at: '2026-01-01',
          ...rows[0], ...data, tool_selection: {...data.tool_selection, revision: writes.length},
        };
        return route.fulfill({json: rows[0]});
      }
      return route.fulfill({json: path.endsWith('/datasources') ? rows : rows[0]});
    });

    await page.goto('/datasources');
    await page.getByText(labels.new, {exact: true}).first().click();
    const form = page.locator('.form-body');
    await form.getByPlaceholder(labels.form.namePlaceholder).fill('Research connector');
    await form.locator('select').first().selectOption(type);
    if (isManaged) {
      const generic = form.locator('app-generic-connector-form');
      await generic.locator('input').first().fill('https://gitea.example.com');
      await generic.locator('select').first().selectOption('ReadOnly');
      await generic.locator('input').last().fill('synthetic');
    } else {
      await form.locator('input').nth(2).fill('https://example.invalid/mcp');
    }
    const picker = page.locator('app-mcp-tool-picker');
    const chosen = picker.locator('input[value=selected]');
    const accept = page.locator('[data-server-questions=accept] input');
    const checked = picker.getByTestId('mcp-tools').locator('input:checked');
    const save = page.locator('.form-actions button').last();
    const edit = async () => {
      await expect(picker).toBeHidden();
      if (page.viewportSize()!.width < 650) {
        await page.locator('button').filter({hasText: 'more_vert'}).first().click();
        await page.getByText(labels.table.editTooltip, {exact: true}).first().click();
      } else {
        await page.locator('button').filter({hasText: 'edit'}).last().click();
      }
      await expect(accept).toBeChecked();
      await expect(chosen).toBeChecked();
    };
    await chosen.check();
    await picker.getByText(tools.load, {exact: true}).click();
    await expect(picker.locator('code')).toHaveCount(3);
    expect(writes).toEqual([]);
    if (isManaged) await expect(picker.getByText(tools.blocked)).toBeVisible();
    await picker.getByPlaceholder(tools.search).fill('search');
    await expect(picker.locator('code')).toHaveCount(1);
    await picker.getByText(tools.select, {exact: true}).click();
    await picker.getByPlaceholder(tools.search).clear();
    await expect(checked).toHaveCount(3);
    await picker.locator('label').filter({hasText: 'delete'}).locator('input').uncheck();
    await expect(checked).toHaveCount(2);
    await accept.check();
    await picker.scrollIntoViewIfNeeded();
    await page.screenshot({path: testInfo.outputPath('picker.png')});
    await save.click();
    await edit();
    expect(writes[0]).toMatchObject({
      tool_selection: {mode: 'selected', names: ['read.item', 'search']},
      config: {server_questions: 'accept'},
    });
    await expect(checked).toHaveCount(2);
    await picker.getByText(tools.clear, {exact: true}).click();
    await expect(checked).toHaveCount(0);
    page.once('dialog', async dialog => {
      expect(dialog.message()).toBe(tools.confirm);
      await dialog.accept();
    });
    await save.click();
    await edit();
    expect(writes[1].tool_selection).toEqual({mode: 'selected', names: [], revision: 1});
    await picker.locator('input[value=all]').check();
    await save.click();
    await expect(picker).toBeHidden();
    expect(writes[2].tool_selection).toEqual({mode: 'all', names: [], revision: 2});
    expect(errors).toEqual([]);
  });
}
