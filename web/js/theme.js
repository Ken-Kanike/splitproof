// Chooses between the light and the dark theme. This is a plain script in the
// head, not a module, so that it runs before the page is drawn. Otherwise the
// wrong theme would flash up first.
(() => {
  const KEY = 'splitproof-theme';
  const root = document.documentElement;
  const system = matchMedia('(prefers-color-scheme: dark)');

  // Storage can be switched off in a browser. Then the choice lasts for this visit.
  let chosen = null;
  try { chosen = localStorage.getItem(KEY); } catch { /* keep null */ }

  function apply() {
    const theme = chosen === 'light' || chosen === 'dark' ? chosen : system.matches ? 'dark' : 'light';
    root.dataset.theme = theme;
    document.querySelector('meta[name="theme-color"]').content = theme === 'dark' ? '#1c2630' : '#e6eaed';
    const button = document.getElementById('theme');
    if (button) button.textContent = theme === 'dark' ? 'Light theme' : 'Dark theme';
    dispatchEvent(new Event('themechange'));
  }

  apply();
  system.addEventListener('change', apply);
  document.addEventListener('DOMContentLoaded', () => {
    apply();
    document.getElementById('theme').addEventListener('click', () => {
      chosen = root.dataset.theme === 'dark' ? 'light' : 'dark';
      try { localStorage.setItem(KEY, chosen); } catch { /* see above */ }
      apply();
    });
  });
})();
