import { fireEvent, render, screen } from '@testing-library/svelte';
import { tick } from 'svelte';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { fakeBrowser } from 'wxt/testing/fake-browser';
import { detectBrowserLanguage, getLanguage, onLanguageChange, resolveLanguageTag, setLanguage, t, tm } from '@/src/i18n';
import { en, type MessageKey } from '@/src/i18n/en';
import { zhCN } from '@/src/i18n/zh-CN';
import { settings, useMemorySettings } from '@/src/settings/settings';
import { DemoEngine, demoPlatform } from '@/src/ui/demo/runtime';
import { DECIDED, demoState } from '@/src/ui/demo/states';
import App from '@/src/ui/surfaces/App.svelte';

describe('i18n catalogs and locale detection', () => {
  afterEach(() => {
    setLanguage('en');
    useMemorySettings(null);
    location.hash = '';
  });

  it('has 100% key and placeholder parity between English and Simplified Chinese', () => {
    const enKeys = Object.keys(en) as MessageKey[];
    const zhKeys = Object.keys(zhCN) as MessageKey[];
    expect(zhKeys.sort()).toEqual([...enKeys].sort());

    const placeholderRe = /%(?:(\d+)\$)?([@d])/g;
    for (const key of enKeys) {
      expect(zhCN[key].trim().length, `empty zh-CN translation for ${key}`).toBeGreaterThan(0);
      const enPlaceholders = [...en[key].matchAll(placeholderRe)].map((m) => m[2]).sort();
      const zhPlaceholders = [...zhCN[key].matchAll(placeholderRe)].map((m) => m[2]).sort();
      expect(zhPlaceholders, `placeholder mismatch for ${key}`).toEqual(enPlaceholders);
    }
  });

  it('detects Chinese and English browser locales cleanly', () => {
    expect(resolveLanguageTag('zh')).toBe('zh-CN');
    expect(resolveLanguageTag('zh-CN')).toBe('zh-CN');
    expect(resolveLanguageTag('zh_Hans_CN')).toBe('zh-CN');
    expect(resolveLanguageTag('zh-SG')).toBe('zh-CN');
    expect(resolveLanguageTag('en-US')).toBe('en');
    expect(resolveLanguageTag('fr-FR')).toBeNull();

    expect(detectBrowserLanguage(['zh-CN', 'en-US'])).toBe('zh-CN');
    expect(detectBrowserLanguage(['fr-FR', 'zh-Hans'])).toBe('zh-CN');
    expect(detectBrowserLanguage(['en-GB', 'zh-CN'])).toBe('en');
    expect(detectBrowserLanguage(['de-DE', 'ja-JP'])).toBe('en');
  });

  it('switches catalogs, formats placeholders, updates document.lang and notifies listeners', () => {
    const listener = vi.fn();
    const stop = onLanguageChange(listener);
    try {
      setLanguage('en');
      expect(getLanguage()).toBe('en');
      expect(t('state.idle')).toBe("Identify what's playing");
      expect(t('result.openIn', 'Spotify')).toBe('Open in Spotify');

      setLanguage('zh-Hans-CN');
      expect(getLanguage()).toBe('zh-CN');
      expect(document.documentElement.lang).toBe('zh-CN');
      expect(listener).toHaveBeenCalledWith('zh-CN');
      expect(t('state.idle')).toBe('识别正在播放的音乐');
      expect(t('result.openIn', 'Spotify')).toBe('在 Spotify 中打开');
      expect(tm({ key: 'result.found', args: ['Houdini', 'Dua Lipa'] })).toBe('已找到 Dua Lipa 的《Houdini》');
      expect(t('mix.identified', 3, 10)).toBe('已识别 3 / 10');
    } finally {
      stop();
    }
  });
});

describe('in-app language switcher in Settings', () => {
  beforeEach(() => {
    fakeBrowser.reset();
    if (typeof globalThis.ResizeObserver === 'undefined') {
      globalThis.ResizeObserver = class {
        observe() {}
        unobserve() {}
        disconnect() {}
      } as unknown as typeof ResizeObserver;
    }
    setLanguage('en');
    useMemorySettings({ ...DECIDED });
    location.hash = '#/settings/general';
  });

  afterEach(() => {
    setLanguage('en');
    useMemorySettings(null);
    location.hash = '';
  });

  it('switches the rendered App UI live between English and Simplified Chinese', async () => {
    const state = demoState('app-settings-general')!;
    const engine = new DemoEngine(state);
    const platform = demoPlatform(state, null);

    render(App, { props: { engine, platform } });
    await tick();
    await new Promise((resolve) => setTimeout(resolve, 20));
    await tick();

    const select = screen.getByLabelText('Language') as HTMLSelectElement;
    expect(select.value).toBe('auto');
    expect(screen.getByRole('heading', { level: 1 }).textContent).toBe('Settings');

    await fireEvent.change(select, { target: { value: 'zh-CN' } });
    await tick();
    await new Promise((resolve) => setTimeout(resolve, 20));
    await tick();

    expect(getLanguage()).toBe('zh-CN');
    expect(await settings.language.getValue()).toBe('zh-CN');
    expect(screen.getByRole('heading', { level: 1 }).textContent).toBe('设置');
    expect(screen.getByLabelText('语言')).toBeTruthy();
    expect(screen.getByText('通用', { selector: 'a' })).toBeTruthy();

    await fireEvent.change(screen.getByLabelText('语言'), { target: { value: 'en' } });
    await tick();
    await new Promise((resolve) => setTimeout(resolve, 20));
    await tick();

    expect(getLanguage()).toBe('en');
    expect(await settings.language.getValue()).toBe('en');
    expect(screen.getByRole('heading', { level: 1 }).textContent).toBe('Settings');
  });
});
