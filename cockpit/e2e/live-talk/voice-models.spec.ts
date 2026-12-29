import {expect, fixtureState, open, test} from './harness';
import {THEMES, wholePicture, words} from './voice-page';

/**
 * ElevenLabs' models in Admin → Models: one click lists them, and an admin adds
 * all or some. The page around the list is not this lane's.
 */

for (const [look, theme] of Object.entries(THEMES)) {
  test(`ElevenLabs' models, some and then all, ${look}`, async ({page}) => {
    const t = words().admin.catalog.discover;
    await open(page, {path: '/admin/models', theme, scenario: {admin: true}});
    await page.getByRole('button', {name: 'Discover', exact: true}).click();

    const pane = page.locator('.discover-pane');
    const row = (id: string) => pane.locator('.subs-model-row').filter({has: page.getByText(id, {exact: true})});
    await expect(pane.locator('.subs-model-row')).toHaveCount(7);
    await expect(row('scribe_v3')).toContainText(t.hears);
    await expect(row('scribe_v3')).toContainText(t.voicesOnly);
    await expect(row('eleven_v4_turbo')).toContainText(t.speaks);
    await expect(row('eleven_v5_preview')).toContainText(t.onRequest);
    await expect(pane).not.toContainText('Cap context window');
    // Nothing of a row stands outside it, at any width.
    const outside = await pane.locator('.subs-model-row').evaluateAll((rows) => rows.flatMap((element) => {
      const {right, bottom} = element.getBoundingClientRect();
      return [...element.querySelectorAll('*')].filter((part) => part.getClientRects().length > 0)
        .filter((part) => part.getBoundingClientRect().right > right + 0.5 || part.getBoundingClientRect().bottom > bottom + 0.5)
        .map((part) => part.textContent?.trim()).filter(Boolean);
    }));
    expect(outside).toEqual([]);
    await wholePicture(page, `${look}-s9-elevenlabs-models`, 1300);

    await row('scribe_v3').getByText('scribe_v3', {exact: true}).click();
    await pane.getByRole('button', {name: 'Add selected (1)'}).click();
    await expect(row('scribe_v3')).toContainText('registered');
    await pane.getByRole('button', {name: /^Add all supported models/}).click();
    await expect(pane.locator('.subs-model-row', {hasText: 'registered'})).toHaveCount(6);
    await expect(pane.locator('.subs-import-result')).toContainText('Added 4');

    const {saved} = await fixtureState(page);
    expect(saved.filter(({request}) => request.endsWith('/models/import')).map(({body}) => body)).toEqual([
      {model_ids: ['scribe_v3'], include_needs_review: false, context_window_cap: null},
      {model_ids: null, include_needs_review: false, context_window_cap: null},
    ]);
    await wholePicture(page, `${look}-s10-elevenlabs-added`, 1300);
  });
}
