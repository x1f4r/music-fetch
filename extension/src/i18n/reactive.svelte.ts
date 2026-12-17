import { getLanguage, onLanguageChange, type ResolvedLanguage } from './index';

let current = $state<ResolvedLanguage>(getLanguage());

onLanguageChange((language) => {
  current = language;
});

/** Reactive bridge so Svelte surfaces re-render immediately when the language changes. */
export const i18nState = {
  get language(): ResolvedLanguage {
    return current;
  },
};
