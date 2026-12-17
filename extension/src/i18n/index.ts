import { en, type MessageKey } from './en';
import { zhCN } from './zh-CN';

export type { MessageKey } from './en';

/** A message to show: a key and its arguments, resolved with `t` at render time. */
export interface Message {
  key: MessageKey;
  args?: readonly (string | number)[];
}

export type LanguageSetting = 'auto' | 'en' | 'zh-CN';
export type ResolvedLanguage = 'en' | 'zh-CN';

const catalogs: Record<ResolvedLanguage, Record<MessageKey, string>> = {
  en,
  'zh-CN': zhCN,
};

let activeLocale: ResolvedLanguage = 'en';
let active: Record<MessageKey, string> = en;
const listeners = new Set<(language: ResolvedLanguage) => void>();

/** Map any BCP-47 tag ("zh-Hans-CN", "zh_CN", "en-US") to a supported catalog. */
export function resolveLanguageTag(tag: string | null | undefined): ResolvedLanguage | null {
  if (!tag) return null;
  const normalized = tag.trim().replace(/_/g, '-').toLowerCase();
  if (!normalized) return null;
  if (normalized === 'zh' || normalized.startsWith('zh-')) return 'zh-CN';
  if (normalized === 'en' || normalized.startsWith('en-')) return 'en';
  return null;
}

/** Detect the best supported language from the browser UI or navigator preferences. */
export function detectBrowserLanguage(candidates?: readonly string[]): ResolvedLanguage {
  const tags: string[] = [];
  if (candidates) {
    tags.push(...candidates);
  } else {
    const extApi = (globalThis as { chrome?: { i18n?: { getUILanguage?: () => string } }; browser?: { i18n?: { getUILanguage?: () => string } } });
    const uiLang = extApi.browser?.i18n?.getUILanguage?.() ?? extApi.chrome?.i18n?.getUILanguage?.();
    if (uiLang) tags.push(uiLang);
    if (typeof navigator !== 'undefined') {
      if (Array.isArray(navigator.languages)) tags.push(...navigator.languages);
      if (navigator.language) tags.push(navigator.language);
    }
  }
  for (const tag of tags) {
    const resolved = resolveLanguageTag(tag);
    if (resolved) return resolved;
  }
  return 'en';
}

export function getLanguage(): ResolvedLanguage {
  return activeLocale;
}

export function onLanguageChange(listener: (language: ResolvedLanguage) => void): () => void {
  listeners.add(listener);
  return () => listeners.delete(listener);
}

/** Pick the catalog for a setting ("auto") or BCP-47 language ("zh-CN" → "zh-CN"); English when none exists. */
export function setLanguage(language: string): ResolvedLanguage {
  const next: ResolvedLanguage =
    !language || language === 'auto' ? detectBrowserLanguage() : (resolveLanguageTag(language) ?? 'en');
  const changed = next !== activeLocale;
  activeLocale = next;
  active = catalogs[next];
  if (typeof document !== 'undefined' && document.documentElement) {
    document.documentElement.lang = next;
  }
  if (changed) {
    for (const listener of listeners) listener(next);
  }
  return next;
}

function format(template: string, args: readonly (string | number)[]): string {
  let next = 0;
  return template.replace(/%(?:(\d+)\$)?([@d])/g, (_, position: string | undefined, type: string) => {
    const value = args[position ? Number(position) - 1 : next++];
    if (value === undefined) return '';
    return type === 'd' && typeof value === 'number' ? Math.round(value).toLocaleString(activeLocale) : String(value);
  });
}

/** The string for `key` with `%@` / `%d` (or `%1$@`) filled from `args`. */
export function t(key: MessageKey, ...args: (string | number)[]): string {
  return format(active[key] ?? en[key], args);
}

export function tm(message: Message): string {
  return t(message.key, ...(message.args ?? []));
}
