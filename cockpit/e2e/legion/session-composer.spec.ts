import type {Locator} from '@playwright/test';
import {box, expect, fixtureState, open, resetFixture, test} from './harness';

const sessionPath = '/sessions/00000005-0000-4000-8000-000000000008';

test('session help always lists all commands and marks those missing from completion once connected', async ({page}) => {
  const phone = page.viewportSize()!.width < 768;
  const german = await page.evaluate(() => navigator.language.startsWith('de'));
  if (phone) await page.setViewportSize({width: 320, height: 640});
  const button = page.getByTestId('session-help');
  const input = page.getByTestId('chat-composer');
  const send = page.getByTestId('chat-send');
  const guide = page.getByRole('dialog', {name: german ? 'Sitzungshilfe' : 'Session help'});
  const commands = guide.locator('code');
  const unavailable = page.getByText(german ? 'Nicht verfügbar' : 'Unavailable here', {exact: true});

  await open(page);
  await expect(input).toHaveAttribute('placeholder', /\/help/);
  await input.fill('/');
  await expect(page.locator('.slash-cmd')).toHaveText(['/help']);
  await input.fill('/help');
  if (phone) await send.tap();
  else await page.keyboard.press('Enter');
  await expect(guide).toBeVisible();
  const catalog = await commands.allTextContents();
  expect(catalog).toEqual(expect.arrayContaining(['/help', '/compact', '/rewind', '/upgrade-workspace']));
  expect(catalog).not.toContain('/supervised');
  await expect(guide.locator('dt').filter({has: unavailable})).toHaveCount(0);
  await page.keyboard.press('Escape');
  await expect(guide).toBeHidden();
  await expect(input).toHaveValue('');
  expect((await fixtureState(page)).creates).toEqual([]);

  await open(page, {path: sessionPath, scenario: {turnStartedAt: new Date().toISOString()}});
  await expect(page.getByTestId('chat-steer')).toBeVisible();
  await input.fill('My draft');
  if (phone) await button.tap();
  else await button.click();
  await expect(guide).toBeVisible();
  await expect(commands).toHaveText(catalog);
  await expect(guide.locator('dt').filter({has: unavailable}).first()).toBeVisible();
  const excluded = await guide.locator('dt').filter({has: unavailable}).locator('code').allTextContents();
  expect(excluded).toContain('/rewind');
  const offered = catalog.filter(command => !excluded.includes(command));
  expect(offered).toContain('/undo');
  expect(await guide.evaluate(el => el.scrollWidth <= el.clientWidth)).toBe(true);
  await guide.getByRole('button').click();
  await expect(input).toHaveValue('My draft');
  await input.fill('/');
  await expect(page.locator('.slash-cmd')).toHaveText(offered);
  if (phone) await page.setViewportSize({width: 320, height: 380});
  for (let i = 1; i < offered.length; i++) await page.keyboard.press('ArrowDown');
  await expect(page.locator('.slash-item.selected')).toBeInViewport();
  await input.fill('/he');
  if (phone) {
    await page.locator('.slash-item').tap();
    await page.setViewportSize({width: 320, height: 640});
  } else {
    await page.keyboard.press('Tab');
  }
  await expect(input).toHaveValue('/help ');
  await expect(send).toHaveAccessibleName(german ? 'Sitzungshilfe öffnen' : 'Open session help');
  await expect(page.getByTestId('chat-steer')).toHaveCount(0);
  await expect(page.getByTestId('chat-stop')).toBeEnabled();
  if (phone) await send.tap();
  else await page.keyboard.press('Enter');
  await expect(commands).toHaveText(catalog);
  await page.keyboard.press('Escape');
  await expect(guide).toBeHidden();
  await expect(input).toHaveValue('');
  if (!phone) await expect(input).toBeFocused();
  await expect(page.getByTestId('chat-steer')).toBeVisible();
  if (!phone) {
    // Reproduce fast paste + Enter in a single render. Stale native text
    // would turn the next /help into a literal /help/help message.
    await input.evaluate((el: HTMLTextAreaElement) => {
      el.value = '/help';
      el.dispatchEvent(new Event('input', {bubbles: true}));
      el.dispatchEvent(new KeyboardEvent('keydown', {key: 'Enter', bubbles: true, cancelable: true}));
    });
    await expect(guide).toBeVisible();
    await page.keyboard.press('Escape');
    await expect(input).toHaveValue('');
    await expect(input).toBeFocused();
  }
});

// An animation name alone doesn't prove that the ring moves.
async function expectRing(stop: Locator, spinning: boolean) {
  const ring = () => stop.evaluate(el => {
    const style = getComputedStyle(el, '::after');
    return {
      transform: style.transform,
      full: style.borderTopColor === style.borderLeftColor,
      visible: style.content !== 'none' && style.borderTopWidth !== '0px',
    };
  });
  await expect(stop).toBeVisible();
  await expect.poll(ring).toMatchObject({visible: true, full: !spinning});
  if (spinning) {
    const first = (await ring()).transform;
    await expect.poll(async () => (await ring()).transform).not.toBe(first);
  } else {
    expect((await ring()).transform).toBe('none');
  }
  await expect(stop).toHaveCSS('transform', 'none');
  await expect(stop.locator('.stop-square')).toHaveCSS('transform', 'none');
}

test('the token strip says what the session has cost, on every width', async ({page}) => {
  const phone = page.viewportSize()!.width < 768;
  if (phone) await page.setViewportSize({width: 320, height: 640});
  await open(page, {path: sessionPath, scenario: {turnStartedAt: new Date(Date.now() - 70_000).toISOString()}});
  const chip = page.getByTestId('session-cost');
  await expect(page.getByRole('timer')).toHaveCount(1);
  await expect(chip).toHaveText(/\$1\.10$/);
  const strip = await box(page.locator('.turn-strip'));
  const cost = await box(chip);
  expect(cost.right).toBeLessThanOrEqual(strip.right + 1);
  expect((await box(page.getByRole('timer'))).right).toBeLessThanOrEqual(cost.left);
  await chip.click();
  const detail = page.locator('#session-cost-detail');
  await expect(detail.getByRole('link')).toHaveAttribute('href', '/settings/usage');
  const card = await box(detail);
  expect(card.left).toBeGreaterThanOrEqual(0);
  expect(card.right).toBeLessThanOrEqual(page.viewportSize()!.width);
  expect(card.bottom).toBeLessThanOrEqual(cost.top);
});

test('the own usage page stays inside the screen', async ({page}) => {
  await open(page, {path: '/settings/usage'});
  await expect(page.locator('.kpi-card').first()).toBeVisible();
  await expect(page.locator('.breakdown-row').first()).toBeVisible();
  const overflow = await page.evaluate(() => document.documentElement.scrollWidth - window.innerWidth);
  expect(overflow).toBeLessThanOrEqual(1);
  await expect(page.locator('.breakdown-row', {hasText: 'deepseek'}).locator('.col-num').last()).toHaveText('—');
});

test('a running session keeps one clock, Stop, Steer and Queue across reload', async ({page}) => {
  const phone = page.viewportSize()!.width < 768;
  if (phone) await page.setViewportSize({width: 320, height: 640});
  await page.emulateMedia({reducedMotion: 'no-preference'});
  await open(page, {
    path: sessionPath,
    scenario: {
      turnStartedAt: new Date(Date.now() - 70_000).toISOString(),
      preferences: {session_enter_action: 'steer'},
    },
  });
  const german = await page.evaluate(() => navigator.language.startsWith('de'));
  const clock = page.getByRole('timer');
  const stop = page.getByTestId('chat-stop');
  const steer = page.getByTestId('chat-steer');
  const queue = page.getByTestId('chat-send');
  const elapsed = german ? /^1 Min\. \d{2} Sek\.$/ : /^1m \d{2}s$/;
  await expect(clock).toHaveCount(1);
  await expect(clock).toHaveText(elapsed);
  await expect(clock).toHaveAttribute('aria-live', 'off');
  await expect(page.locator('[role="status"] [role="timer"]')).toHaveCount(0);
  const first = await clock.innerText();
  await expect(clock).not.toHaveText(first);
  await expectRing(stop, true);
  const toggle = page.locator('.turn-clock');
  await toggle.click();
  await expect(clock).toHaveCount(0);
  await expect(stop).not.toHaveAttribute('data-stop-ring');
  await expect(stop).toBeEnabled();
  await toggle.click();
  await expect(clock).toHaveText(elapsed);
  await page.emulateMedia({reducedMotion: 'reduce'});
  await expectRing(stop, false);

  await page.reload({waitUntil: 'domcontentloaded'});
  await expect(clock).toHaveText(elapsed);
  await expect(stop).toHaveAccessibleName(german ? 'Stoppen' : 'Stop');
  await expect(steer).toHaveAccessibleName(german ? 'Nachsteuern' : 'Steer');
  await expect(queue).toHaveAccessibleName(german ? 'Einreihen' : 'Queue');
  const input = page.getByTestId('chat-composer');
  // fill() and locator.press() focus the field themselves, masking a
  // cancelled pointerdown that prevents users from placing the caret.
  await input.blur();
  await expect(input).not.toBeFocused();
  if (phone) await input.tap();
  else await input.click();
  await expect(input).toBeFocused();
  await page.keyboard.type('Keep this draft');
  await expect(input).toHaveValue('Keep this draft');
  for (const action of [steer, queue, stop]) {
    await expect(action).toBeEnabled();
    const rect = await box(action);
    expect(rect.left).toBeGreaterThanOrEqual(0);
    expect(rect.right).toBeLessThanOrEqual(page.viewportSize()!.width);
  }
  expect((await box(steer)).right).toBeLessThanOrEqual((await box(queue)).left);
  expect((await box(queue)).right).toBeLessThanOrEqual((await box(stop)).left);
  if (phone) {
    await input.press('Enter');
    await expect(input).toHaveValue('Keep this draft\n');
  } else {
    await expect(steer).toHaveAttribute('aria-keyshortcuts', 'Enter');
  }
});

test('Stop animation choices persist and override only the ring motion', async ({page}) => {
  // open() clears localStorage on every navigation. Keep this fresh context's choices.
  await resetFixture(page, {turnStartedAt: new Date().toISOString()});
  const german = await page.evaluate(() => navigator.language.startsWith('de'));
  const select = page.getByRole('combobox', {name: german ? 'Animation der Stopptaste' : 'Stop button animation'});
  const stop = page.getByTestId('chat-stop');
  for (const [mode, reducedMotion] of [['always', 'reduce'], ['never', 'no-preference']] as const) {
    await page.emulateMedia({reducedMotion});
    await page.goto('/settings/general', {waitUntil: 'domcontentloaded'});
    await expect(select).toHaveValue(mode === 'always' ? 'system' : 'always');
    await select.selectOption(mode);
    await page.goto(sessionPath, {waitUntil: 'domcontentloaded'});
    await expectRing(stop, mode === 'always');
    await expect(page.getByRole('timer')).toBeVisible();
  }
});

test('Up and the pencil edit in the composer, Down restores the draft, Enter never resends', async ({page}) => {
  const phone = page.viewportSize()!.width < 768;
  if (phone) await page.setViewportSize({width: 320, height: 640});
  const now = new Date().toISOString();
  const items = ['waiting', 'held'].map((state, index) => ({
    id: 'bbbbbbbb-1111-4000-8000-00000000000' + index, request_id: 'request-' + index,
    state, action: index ? 'steer' : 'queue', content: index ? 'Check Safari' : 'Update docs',
    version: 1, ordinal: index + 1, conversation_revision: 0, message_id: null,
    created_at: now, updated_at: now, activation_id: null, turn_id: 3,
  }));
  const writes: string[] = [];
  await page.route(/\/submissions(?:[/?]|$)/, async route => {
    const req = route.request();
    if (req.method() === 'GET') {
      const response = await route.fetch();
      const page = await response.json();
      return route.fulfill({response, json: {...page, cursor: items[0].version + items[1].version, items}});
    }
    const item = items.find(row => req.url().endsWith('/' + row.id));
    if (req.method() !== 'PATCH' || !item) return route.abort();
    const body = req.postDataJSON();
    expect(body.expected_version).toBe(item.version);
    writes.push(body.content);
    item.content = body.content;
    item.version++;
    return route.fulfill({json: {accepted: true, item}});
  });
  await open(page, {path: sessionPath, scenario: {turnStartedAt: now}});
  const input = page.getByTestId('chat-composer');
  const save = page.getByTestId('chat-save-submission');
  const edit = page.getByTestId('chat-edit-submission');
  await expect(edit).toHaveCount(2);
  await input.fill('First line\nSecond line');
  await input.press('ArrowUp');
  await expect(input).toHaveValue('First line\nSecond line');
  await input.fill('A long draft that wraps onto several lines at every tested screen size. '.repeat(5));
  await input.press('ArrowUp');
  await expect(input).toHaveValue(/^A long draft/);
  await input.fill('My draft');
  await input.press('ArrowUp');
  await expect(input).toHaveValue('Check Safari');
  await expect(page.getByTestId('chat-stop')).toBeEnabled();
  await expect(page.getByTestId('chat-send')).toHaveCount(0);
  await input.press('ArrowUp');
  await expect(input).toHaveValue('Update docs');
  await input.press('ArrowUp');
  await expect(input).toHaveValue('Move Thursday’s review to Friday afternoon.');
  // On the phone this prompt wraps. Repeated arrows still step through history.
  await input.press('ArrowUp');
  await expect(input).toHaveValue('Plan my week: three deep-work blocks and the two reviews.');
  for (const text of ['Move Thursday’s review to Friday afternoon.', 'Update docs', 'Check Safari', 'My draft']) {
    await input.press('ArrowDown');
    await expect(input).toHaveValue(text);
  }
  expect(writes).toEqual([]);
  await edit.last().click();
  await expect(input).toBeFocused();
  await expect(input).toHaveValue('Update docs');
  await expect(page.locator('.composer-wrap textarea')).toHaveCount(1);
  if (phone) {
    await input.fill('Review docs');
  } else {
    await input.click({position: {x: 15, y: 20}});
    await page.keyboard.press('Shift+End');
    await page.keyboard.type('Review docs');
    await expect(input).toHaveValue('Review docs');
  }
  expect((await box(save)).right).toBeLessThanOrEqual((await box(page.getByTestId('chat-stop'))).left);
  if (phone) {
    await input.press('Enter');
    await expect(input).toHaveValue('Review docs\n');
    await save.click();
  } else {
    await input.press('Enter');
  }
  await expect(input).toHaveValue('My draft');
  await expect(page.getByTestId('chat-followups')).toContainText('Review docs');
  await input.press('ArrowUp');
  await input.fill('Discard me');
  await input.press('Escape');
  await expect(input).toHaveValue('My draft');
  await input.press('ArrowUp');
  await input.fill('Check Firefox');
  await save.click();
  await expect(input).toHaveValue('My draft');

  // The next submissions poll picks up a handoff while the editor is open.
  await edit.last().click();
  await expect(save).toBeVisible();
  await input.fill('Late change');
  items[0].version++;
  items[0].state = 'starting';
  const keep = page.getByTestId('chat-keep-edit');
  await expect(keep).toBeVisible();
  await expect(save).toHaveCount(0);
  if (!phone) await input.press('Enter');
  await expect(input).toHaveValue('Late change');
  expect((await box(keep)).right).toBeLessThanOrEqual((await box(page.getByTestId('chat-stop'))).left);
  await keep.click();
  await expect(input).toHaveValue('My draft\n\nLate change');
  expect(writes).toEqual(['Review docs', 'Check Firefox']);
});
