import type {Page} from '@playwright/test';
import {expect, fixtureState, type Frame, open, resetFixture, type Scenario, sendFrames, test} from './harness';

/**
 * Opening a session at the message a search result names
 * (`/sessions/<id>?message=<row id>&turn=<turn>`): the searched words stand in
 * the middle of the screen, whatever hid them, and stay there while the page
 * still changes.
 *
 * The words travel beside the address, never in it. So the cases with words
 * click a result in the search dialog; what the server finds comes from here.
 *
 * OPEN_AT_MESSAGE_SHOTS=<dir> keeps a picture of every case.
 */

const THREAD = '00000005-0000-4000-8000-000000000008';
const PATH = `/sessions/${THREAD}`;
const SEARCH = '**/api/sessions/search';

interface Target {
  message: string;
  turn?: number;
  words?: string[];
}
type Row = Record<string, unknown>;

const id = (n: number) => `99999999-0000-4000-8000-${String(n).padStart(12, '0')}`;
const LOREM =
  'The plan for the week has three blocks of quiet work and two reviews, and every block ends with a short note on what is left. ';
/** What a message with a file carries: the picture above the answer is loaded after the text. */
const PICTURE_HINT = '\n\n[Attached files in uploads/: photo.png]';

function row(role: string, turn: number, content: string, extra: Row = {}): Row {
  const seq = Number(extra['seq'] ?? turn * 10 + (role === 'human' ? 1 : 5));
  return {
    id: id(seq), seq: String(seq), role, content, tool_calls: null, turn_number: turn,
    created_at: new Date(Date.UTC(2026, 11, 3, 7, 0, seq)).toISOString(), ...extra, ...{seq: String(seq)},
  };
}

/** `count` ordinary turns; `at` replaces the rows of single turns. */
function conversation(count: number, at: Record<number, Row[]> = {}): Row[] {
  return Array.from({length: count}, (_, i) => i + 1).flatMap((turn) => at[turn] ?? [
    row('human', turn, `Question number ${turn}: what is next?`),
    row('ai', turn, `Answer number ${turn}. ${LOREM.repeat(3)}`),
  ]);
}

/** Search for the words and click the one result, which is that message. */
async function clickResult(page: Page, {message, turn, words = []}: Target): Promise<void> {
  const match = {message_id: message, turn_number: turn ?? null, role: 'ai', passage: words.join(' ')};
  const session = {
    id: THREAD, user_id: null, title: 'The session', project_id: null, status: 'active',
    shown_at: '2026-12-03T07:00:00Z', match,
  };
  await page.unroute(SEARCH);
  await page.route(SEARCH, (route) => {
    const mine = (route.request().postDataJSON() as {scope: string}).scope === 'mine';
    return route.fulfill({json: {words, sessions: mine ? [session] : [], has_more: false}});
  });
  await page.keyboard.press('Control+k');
  const dialog = page.locator('app-search-dialog');
  await dialog.getByRole('combobox').fill(words.join(' ') || 'anything');
  await dialog.locator('[data-group="own"] a').click();
  // The word of an earlier result keeps its mark until then, under the dialog.
  await expect(dialog.getByRole('dialog')).toHaveCount(0);
  await page.locator('.messages').waitFor({state: 'attached'});
}

/** Start on the New chat screen and open a result from there. */
async function openResult(page: Page, scenario: Scenario, target: Target, theme?: 'senate'): Promise<void> {
  await open(page, {scenario, theme});
  await expect(page.locator('.empty-title')).toBeVisible();
  await clickResult(page, target);
}

/** The same address in a new tab: no words. This works on every build. */
async function openLink(page: Page, scenario: Scenario, {message, turn}: Target): Promise<void> {
  await open(page, {path: `${PATH}?message=${message}${turn ? `&turn=${turn}` : ''}`, scenario});
}

interface Spot {
  /** The first marked word: its text and place, null without a mark. */
  word: {text: string; top: number; bottom: number; left: number; right: number; onTop: boolean} | null;
  /** The tinted message. */
  message: {top: number; bottom: number; focused: boolean; lit: boolean} | null;
  view: {top: number; bottom: number; left: number; right: number};
  scrollTop: number;
  fromEnd: number;
}

function spot(page: Page): Promise<Spot> {
  return page.evaluate(() => {
    const scroller = document.querySelector('.messages');
    // Between two pages there is none.
    if (!scroller) {
      return {word: null, message: null, view: {top: 0, bottom: 0, left: 0, right: 0}, scrollTop: 0, fromEnd: 0};
    }
    const box = scroller.getBoundingClientRect();
    const mark = [...((CSS as any).highlights.get('search-target') ?? [])][0] as Range | undefined;
    const rect = mark?.getClientRects()[0];
    const target = document.querySelector('.search-target');
    const at = rect && document.elementFromPoint((rect.left + rect.right) / 2, (rect.top + rect.bottom) / 2);
    const own = mark?.startContainer.parentElement;
    return {
      word: mark && rect ? {
        text: mark.toString(), top: rect.top, bottom: rect.bottom, left: rect.left, right: rect.right,
        onTop: !!at && !!own && (own.contains(at) || at.contains(own)),
      } : null,
      message: target && {
        top: target.getBoundingClientRect().top, bottom: target.getBoundingClientRect().bottom,
        focused: document.activeElement === target, lit: target.classList.contains('search-target--lit'),
      },
      view: {
        top: box.top, bottom: Math.min(box.bottom, innerHeight), left: box.left, right: Math.min(box.right, innerWidth),
      },
      scrollTop: scroller.scrollTop,
      fromEnd: scroller.scrollHeight - scroller.scrollTop - scroller.clientHeight,
    };
  });
}

/** The word is on the screen, near its middle, with nothing over it. */
function expectWordInTheMiddle(now: Spot, text: string): void {
  expect(now.word, 'a marked word').not.toBeNull();
  const {word, view} = now as Spot & {word: NonNullable<Spot['word']>};
  expect(word.text.toLowerCase()).toBe(text);
  expect(word.onTop, 'nothing covers the word').toBe(true);
  expect(word.left).toBeGreaterThanOrEqual(view.left);
  expect(word.right).toBeLessThanOrEqual(view.right);
  const middle = (view.top + view.bottom) / 2;
  expect(Math.abs((word.top + word.bottom) / 2 - middle), 'distance of the word from the middle').toBeLessThan(4);
}

/** Wait until the word is there, then look every frame-ish moment for `ms`. */
async function expectHeld(page: Page, text: string, ms = 2_500): Promise<Spot> {
  await expect.poll(async () => (await spot(page)).word?.text.toLowerCase() ?? null).toBe(text);
  const until = Date.now() + ms;
  let last = await spot(page);
  while (Date.now() < until) {
    expectWordInTheMiddle(last, text);
    await page.waitForTimeout(60);
    last = await spot(page);
  }
  return last;
}

async function expectPlainAddress(page: Page): Promise<void> {
  await expect.poll(() => page.evaluate(() => location.pathname + location.search)).toBe(PATH);
}

async function shoot(page: Page, name: string): Promise<void> {
  const dir = process.env['OPEN_AT_MESSAGE_SHOTS'];
  if (dir) await page.screenshot({path: `${dir}/${test.info().project.name}-${name}.png`});
}

const notice = (page: Page) => page.getByText('This message is no longer in the session');
const pill = (page: Page) => page.locator('.jump-latest');

test('a message far above the drawn window', async ({page}) => {
  const messages = conversation(120, {
    7: [row('human', 7, 'And the numbers?'), row('ai', 7, `${LOREM.repeat(4)}\n\nThe **invoice** export fails for one customer.`)],
  });
  await openResult(page, {messages}, {message: id(75), turn: 7, words: ['invoice', 'export']});
  await expect.poll(async () => (await spot(page)).word?.text ?? null).toBe('invoice');
  await shoot(page, 'above-window');
  const now = await expectHeld(page, 'invoice');
  expect(now.message?.focused).toBe(true);
  await expectPlainAddress(page);
  // The way back, although no message arrived.
  await expect(pill(page)).toHaveText(/Jump to latest$/);
  await pill(page).click();
  await expect.poll(async () => (await spot(page)).fromEnd).toBeLessThan(2);
  await expect(pill(page)).toHaveCount(0);
});

test('a link opened in a new tab leads to the top of the message', async ({page}) => {
  // Tall code blocks above it fold after they were drawn.
  const code = `\`\`\`python\n${Array.from({length: 80}, (_, i) => `line_${i} = ${i}`).join('\n')}\n\`\`\``;
  const messages = conversation(120, {
    5: [row('human', 5, 'The script?'), row('ai', 5, code)],
    6: [row('human', 6, 'And the other one?'), row('ai', 6, code)],
    7: [row('human', 7, 'And the numbers?'), row('ai', 7, LOREM.repeat(60))],
  });
  await openLink(page, {messages}, {message: id(75), turn: 7});
  await expect(page.locator('.search-target')).toBeVisible();
  await expect(page.locator('details.code-collapse')).toHaveCount(2);
  for (let i = 0; i < 20; i++) {
    const now = await spot(page);
    expect(now.word).toBeNull();
    expect(now.message!.top - now.view.top).toBeGreaterThanOrEqual(0);
    expect(now.message!.top - now.view.top).toBeLessThan(40);
    await page.waitForTimeout(100);
  }
  await expectPlainAddress(page);
  await shoot(page, 'new-tab');
});

test('the middle of a very long answer', async ({page}) => {
  const long = `${LOREM.repeat(150)}\n\n## Second part\n\n- one\n- the zebra is **here**\n\n${LOREM.repeat(150)}`;
  const messages = conversation(20, {9: [row('human', 9, 'Tell me all.'), row('ai', 9, long)]});
  await openResult(page, {messages}, {message: id(95), turn: 9, words: ['zebra']});
  await expectHeld(page, 'zebra');
  await shoot(page, 'long-answer');
});

test('a long user message that is folded', async ({page}) => {
  const lines = Array.from({length: 60}, (_, i) => `Line ${i + 1} of my list`);
  lines[40] = 'Line 41 names the zebra';
  const messages = conversation(20, {9: [row('human', 9, lines.join('\n')), row('ai', 9, 'Noted.')]});
  await openResult(page, {messages}, {message: id(91), turn: 9, words: ['zebra']});
  await expectHeld(page, 'zebra');
  await expect(page.locator('.search-target details.user-text-collapsible')).toHaveAttribute('open', '');
  await shoot(page, 'folded-user-message');
});

test('a tall code block that is folded, on a line wider than the screen', async ({page}) => {
  const code = Array.from({length: 80}, (_, i) => `def step_${i}(value):  # nothing special\n    return value + ${i}`);
  code[50] = `result = compute(${Array.from({length: 30}, (_, i) => `argument_${i}=${i}`).join(', ')}, invoice.total(42))`;
  const messages = conversation(20, {
    9: [row('human', 9, 'The script?'), row('ai', 9, `Here:\n\n\`\`\`python\n${code.join('\n')}\n\`\`\`\n\nDone.`)],
  });
  // The colouring splits this word over several elements.
  await openResult(page, {messages}, {message: id(95), turn: 9, words: ['invoice.total(42)']});
  await expectHeld(page, 'invoice.total(42)');
  await expect(page.locator('.search-target details.code-collapse')).toHaveAttribute('open', '');
  await shoot(page, 'code-block');
});

test("a quiet wake of an officer, in what it said before its last words", async ({page}) => {
  const sleep = (seq: number) => ({
    tool_calls: [{id: `sleep-${seq}`, name: 'sleep', args: {minutes: 30, reason: 'all quiet'}}],
  });
  const wake = (turn: number, first: string): Row[] => [
    row('event', turn, `[SITREP] ${turn}: nothing new`, {seq: turn * 10 + 1}),
    row('ai', turn, first, {seq: turn * 10 + 5, tool_calls: [{id: `t-${turn}`, name: 'sleep', args: {minutes: 5}}]}),
    row('tool', turn, 'ok', {seq: turn * 10 + 6, tool_call_id: `t-${turn}`}),
    row('ai', turn, 'All quiet, back to sleep.', {seq: turn * 10 + 7, ...sleep(turn)}),
    row('tool', turn, 'ok', {seq: turn * 10 + 8, tool_call_id: `sleep-${turn}`}),
  ];
  const messages = Array.from({length: 80}, (_, i) => i + 1)
    .flatMap((turn) => wake(turn, turn === 31 ? 'I looked at the zebra and it is fine.' : 'I looked at the mail.'));
  await openResult(
    page, {messages, officer: true, threadDelayMs: 2_500}, {message: id(315), turn: 31, words: ['zebra']},
  );
  // The page learns that this is an officer after the history: only then the
  // other wakes fold to one line each, and the message must stand through it.
  await expectHeld(page, 'zebra', 300);
  await expect(page.getByTestId('wake-cycle')).toHaveCount(0);
  await expect(page.getByTestId('wake-cycle').first()).toBeVisible();
  await expectHeld(page, 'zebra');
  // Only that wake is drawn in full, and the reader can scroll on from it.
  await expect(page.locator('.search-target')).toContainText('I looked at the zebra');
  expect((await spot(page)).scrollTop).toBeGreaterThan(120);
  await shoot(page, 'quiet-wake');
});

test('a picture above it that comes late', async ({page}) => {
  const messages = conversation(20, {
    9: [row('human', 9, `Look at this${PICTURE_HINT}`), row('ai', 9, 'It shows a zebra.')],
  });
  await openResult(page, {messages, pictureDelayMs: 2_500}, {message: id(95), turn: 9, words: ['zebra']});
  await expectHeld(page, 'zebra', 1_000);
  const before = (await spot(page)).scrollTop;
  await expect(page.locator('app-attachment-thumb img').first()).toBeVisible();
  const now = await expectHeld(page, 'zebra', 1_500);
  expect(now.scrollTop, 'the picture took room above the message').toBeGreaterThan(before + 20);
  await shoot(page, 'late-picture');
});

test('the cached copy first, then the answer of the server', async ({page}) => {
  const early = conversation(80, {7: [row('human', 7, 'So?'), row('ai', 7, `${LOREM.repeat(5)} The zebra is here.`)]});
  await openResult(page, {messages: early}, {message: id(75), turn: 7, words: ['zebra']});
  await expectHeld(page, 'zebra', 500);

  // Again from the start: the rows are kept, and the server answers late, with more.
  const later = [...early, ...conversation(90).slice(160)];
  await openResult(page, {messages: later, messagesDelayMs: 1_500}, {message: id(75), turn: 7, words: ['zebra']});
  await expectHeld(page, 'zebra', 300);
  expect(await page.getByText('Question number 90').count(), 'the server has not answered yet').toBe(0);
  await shoot(page, 'cached-copy');
  await expectHeld(page, 'zebra', 3_000);
  await shoot(page, 'server-answer');
  await expect(page.getByText('Question number 90')).toHaveCount(1);

  // A message the kept copy lacks: at the end first, then there.
  const newest = [...later, ...conversation(140).slice(180, 280)];
  newest[newest.length - 99] = row('ai', 91, 'The giraffe came later.');
  await openResult(page, {messages: newest, messagesDelayMs: 1_000}, {message: id(915), turn: 91, words: ['giraffe']});
  await expect(page.getByText('Question number 90')).toHaveCount(1);
  await expect(notice(page)).toHaveCount(0);
  await expectHeld(page, 'giraffe');
  await expect(notice(page)).toHaveCount(0);
});

test('a message that is gone, and a server that does not answer', async ({page}) => {
  const messages = conversation(80);
  await openLink(page, {messages, messagesDelayMs: 1_500}, {message: id(1), turn: 7});
  await expect(page.locator('.messages')).toBeVisible();
  await page.waitForTimeout(300);
  await expect(notice(page), 'nothing is said before the server has answered').toHaveCount(0);
  await expect(notice(page)).toBeVisible();
  expect((await spot(page)).fromEnd).toBeLessThan(2);
  await expectPlainAddress(page);
  await shoot(page, 'gone');

  // Unreachable: the kept copy lacks the message, which proves nothing.
  await openLink(page, {messages, messagesFail: true}, {message: id(2)});
  await expect(page.getByText('Question number 80')).toHaveCount(1);
  await expectPlainAddress(page);
  await expect(notice(page)).toHaveCount(0);
  expect((await spot(page)).fromEnd).toBeLessThan(2);

  // With its turn in the link, the kept copy at least has the turn.
  await openLink(page, {messages, messagesFail: true}, {message: id(2), turn: 7});
  await expect(page.locator('.search-target')).toContainText('Answer number 7');
  await expectPlainAddress(page);
  await expect(notice(page)).toHaveCount(0);
});

test('the same result twice, in the session that is open', async ({page}) => {
  const messages = conversation(80, {7: [row('human', 7, 'So?'), row('ai', 7, `${LOREM.repeat(5)} The zebra is here.`)]});
  const target = {message: id(75), turn: 7, words: ['zebra']};
  await openResult(page, {messages}, target);
  await expectHeld(page, 'zebra', 500);
  await expectPlainAddress(page);
  await page.locator('.messages').hover();
  await page.mouse.wheel(0, 300);
  await pill(page).click();
  await expect.poll(async () => (await spot(page)).fromEnd).toBeLessThan(2);
  const calls = (await fixtureState(page)).calls.length;
  // Every navigation fades the page. Here the fade would flash the text.
  await page.evaluate(() => {
    const fades: string[] = ((window as any).fades = []);
    const start = document.startViewTransition.bind(document);
    document.startViewTransition = ((update: () => void) => {
      const transition = start(update);
      transition.ready.then(() => fades.push('played'), () => fades.push('skipped'));
      return transition;
    }) as typeof document.startViewTransition;
  });

  await clickResult(page, target);
  const again = await expectHeld(page, 'zebra', 500);
  expect(again.message?.lit).toBe(true);
  await shoot(page, 'second-click');
  await expectPlainAddress(page);
  await expect.poll(() => page.evaluate(() => (window as any).fades)).toEqual(['skipped', 'skipped']);
  // The open session was not opened again, and its history not read again.
  const since = (await fixtureState(page)).calls.slice(calls);
  expect(since.filter((call) => /connection|prepare|\/messages|\/stream|\/state/.test(call))).toEqual([]);
});

test('while an answer streams', async ({page}) => {
  const messages = conversation(80, {7: [row('human', 7, 'So?'), row('ai', 7, `${LOREM.repeat(5)} The zebra is here.`)]});
  await openResult(page, {messages}, {message: id(75), turn: 7, words: ['zebra']});
  await expectHeld(page, 'zebra', 300);
  await sendFrames(page, [{method: 'turn.started', params: {turn_id: 81}}]);
  const stream = (async () => {
    for (let i = 0; i < 40; i++) {
      await sendFrames(page, [{method: 'token', params: {content: `Word ${i}. ${LOREM}`}}]);
      await page.waitForTimeout(50);
    }
  })();
  await expectHeld(page, 'zebra', 3_000);
  await stream;
  await shoot(page, 'while-streaming');
  // The reader scrolls away and the running answer does not pull them back.
  await page.locator('.messages').hover();
  await page.mouse.wheel(0, 300);
  await page.waitForTimeout(200);
  const left = (await spot(page)).scrollTop;
  await sendFrames(page, [{method: 'token', params: {content: LOREM.repeat(10)}}]);
  await page.waitForTimeout(300);
  expect(Math.abs((await spot(page)).scrollTop - left)).toBeLessThan(2);
  await expect(pill(page)).toBeVisible();
});

test('text of the running answer, which has no id yet', async ({page}) => {
  await openResult(page, {messages: conversation(60)}, {message: id(605), turn: 60});
  await expect(page.locator('.search-target')).toBeVisible();
  await expect(page.getByText('Question number 60')).toHaveCount(1);
  const long: Frame[] = [
    {method: 'turn.started', params: {turn_id: 61}},
    {method: 'token', params: {content: `${LOREM.repeat(20)}\n\nThe zebra came.\n\n`}},
    {method: 'token', params: {content: LOREM.repeat(20)}},
    {method: 'turn.completed', params: {turn_id: 61}},
  ];
  await sendFrames(page, long);
  await clickResult(page, {message: id(615), turn: 61, words: ['zebra']});
  await expectHeld(page, 'zebra');
});

test('the newest turn, which the event log rebuilds under another id', async ({page}) => {
  const answer = `${LOREM.repeat(20)}\n\nThe zebra came.\n\n${LOREM.repeat(20)}`;
  const messages = conversation(60, {60: [row('human', 60, 'So?'), row('ai', 60, answer)]});
  const replay: Frame[] = [
    {method: 'turn.started', params: {turn_id: 60}},
    ...(answer.match(/[\s\S]{1,200}/g) ?? []).map((content) => ({method: 'token', params: {content}})),
    {method: 'turn.completed', params: {turn_id: 60}},
  ];
  // Without the turn in the link: the row's own turn is remembered from history.
  await openResult(page, {messages}, {message: id(605), words: ['zebra']});
  await expectHeld(page, 'zebra', 500);
  await expect(page.locator(`[data-turn-id="${id(605)}"]`)).toHaveCount(1);
  await sendFrames(page, replay);
  await expect(page.locator('[data-turn-id="60"]')).toHaveCount(1);
  await expect(page.locator(`[data-turn-id="${id(605)}"]`)).toHaveCount(0);
  await expectHeld(page, 'zebra');
  await expect(notice(page)).toHaveCount(0);
});

test('a correction', async ({page}) => {
  const messages = conversation(80, {
    7: [
      row('human', 7, 'So?'), row('ai', 7, LOREM, {seq: 75}),
      row('correction', 7, 'No, I meant the zebra.', {seq: 76}), row('ai', 7, 'Then so.', {seq: 77}),
    ],
  });
  await openResult(page, {messages}, {message: id(76), turn: 7, words: ['zebra']});
  await expectHeld(page, 'zebra', 800);
  await expect(page.getByTestId('chat-correction').first()).toHaveClass(/search-target/);
});

test('the reader takes over', async ({page}) => {
  const messages = conversation(60, {9: [row('human', 9, `Look${PICTURE_HINT}`), row('ai', 9, 'It shows a zebra.')]});
  await openResult(page, {messages, pictureDelayMs: 2_000}, {message: id(95), turn: 9, words: ['zebra']});
  await expectHeld(page, 'zebra', 300);
  await page.locator('.messages').hover();
  await page.mouse.wheel(0, 200);
  await page.waitForTimeout(200);
  const place = (await spot(page)).scrollTop;
  await expect(page.locator('app-attachment-thumb img').first()).toBeVisible();
  await page.waitForTimeout(300);
  expect(Math.abs((await spot(page)).scrollTop - place), 'nothing scrolls after the reader did').toBeLessThan(2);
});

test('the canvas in front makes room for the message', async ({page}) => {
  test.skip(!page.viewportSize() || page.viewportSize()!.width > 768, 'only a phone shows one of the two');
  const messages = conversation(80, {7: [row('human', 7, 'So?'), row('ai', 7, `${LOREM.repeat(5)} The zebra is here.`)]});
  await openResult(page, {messages}, {message: id(805), turn: 80});
  await expect(page.locator('.search-target')).toBeVisible();
  await page.locator('.canvas-toggle-wrap').last().locator('button').click();
  await expect(page.locator('#chat-panel')).toHaveAttribute('inert', '');
  await shoot(page, 'canvas-in-front');
  await clickResult(page, {message: id(75), turn: 7, words: ['zebra']});
  await expect(page.locator('#chat-panel')).not.toHaveAttribute('inert', '');
  const now = await expectHeld(page, 'zebra');
  expect(now.message?.focused).toBe(true);
  await shoot(page, 'canvas-made-room');
});

test('opening at a message asks the server for nothing else than opening does', async ({page}) => {
  const messages = conversation(60);
  const callsOf = async (path: string) => {
    await open(page, {path, scenario: {messages}});
    await expect(page.getByText('Question number 60')).toHaveCount(1);
    await page.waitForTimeout(1_500);
    // The rail reads its list after every navigation, so also after the one
    // that takes the message out of the address.
    return (await fixtureState(page)).calls.filter((call) => call !== 'GET /api/persistent/threads').sort();
  };
  await callsOf(PATH); // the first visit fills the page's own store
  const plain = await callsOf(PATH);
  expect(await callsOf(`${PATH}?message=${id(75)}&turn=7`)).toEqual(plain);
});

test('a browser that cannot mark words, for a reader who wants no motion', async ({page}) => {
  await page.emulateMedia({reducedMotion: 'reduce'});
  await page.addInitScript(() => { delete (window as any).Highlight; });
  const messages = conversation(80, {7: [row('human', 7, 'So?'), row('ai', 7, `${LOREM.repeat(5)} The zebra is here.`)]});
  await openResult(page, {messages}, {message: id(75), turn: 7, words: ['zebra']});
  await expect(page.locator('.search-target--lit')).toBeVisible();
  const {word, middle, fade} = await page.evaluate(() => {
    const target = document.querySelector('.search-target')!;
    const walker = document.createTreeWalker(target, NodeFilter.SHOW_TEXT);
    let node = walker.nextNode() as Text;
    while (!node.data.includes('zebra')) node = walker.nextNode() as Text;
    const range = document.createRange();
    range.setStart(node, node.data.indexOf('zebra'));
    range.setEnd(node, node.data.indexOf('zebra') + 5);
    const rect = range.getBoundingClientRect();
    const box = document.querySelector('.messages')!.getBoundingClientRect();
    target.classList.remove('search-target--lit');
    return {
      word: (rect.top + rect.bottom) / 2, middle: (box.top + box.bottom) / 2,
      fade: parseFloat(getComputedStyle(target).transitionDuration),
    };
  });
  expect(Math.abs(word - middle)).toBeLessThan(4);
  expect(fade).toBeLessThan(0.01);
});

for (const theme of ['travertine', 'senate'] as const) {
  test(`the look in ${theme}`, async ({page}) => {
    const messages = conversation(20, {9: [
      row('human', 9, 'Where is the zebra?'),
      row('ai', 9, 'The zebra and the `zebra` in **zebra** land.\n\n```python\nzebra = "zebra"\n```\n'),
    ]});
    const words = ['zebra'];
    await openResult(page, {messages}, {message: id(95), turn: 9, words}, theme === 'senate' ? 'senate' : undefined);
    await expectHeld(page, 'zebra', 300);
    await shoot(page, `look-${theme}-answer`);
    await clickResult(page, {message: id(91), turn: 9, words});
    await expect(page.locator('.search-target')).toContainText('Where is the zebra?');
    await expectHeld(page, 'zebra', 300);
    await shoot(page, `look-${theme}-question`);
    await expect.poll(async () => (await spot(page)).message?.lit).toBe(false);
    await shoot(page, `look-${theme}-after`);
  });
}
