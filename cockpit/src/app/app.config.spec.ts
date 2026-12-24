import {describe, expect, it, vi} from 'vitest';
import {authBootstrap} from './app.config';
import {I18nService} from './core/services/i18n.service';
import {SettingsService} from './core/services/settings.service';
import {UserService} from './core/services/user.service';

describe('authBootstrap', () => {
  it('renders nothing before both the user and the language file are there', async () => {
    let fileArrives!: () => void;
    const i18n = {applyInitialLanguage: vi.fn(() => new Promise<void>((done) => (fileArrives = done)))};
    const user = {loadCurrentUser: vi.fn().mockResolvedValue(true), loadUsers: vi.fn()};
    const settings = {loadPreferences: vi.fn()};
    let started = false;
    const bootstrap = authBootstrap(
      user as unknown as UserService,
      i18n as unknown as I18nService,
      settings as unknown as SettingsService,
    )().then(() => (started = true));

    await new Promise((done) => setTimeout(done));
    // The file is not what the user's own data waits for.
    expect(settings.loadPreferences).toHaveBeenCalledOnce();
    expect(started).toBe(false);

    fileArrives();
    await bootstrap;
    expect(started).toBe(true);
  });
});
