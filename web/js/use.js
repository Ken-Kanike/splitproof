// Copy buttons for the code on the page about using the database. Without this
// script the page is complete, and the buttons stay hidden.

const announcer = document.getElementById('announcer');

for (const figure of document.querySelectorAll('.code')) {
  const button = figure.querySelector('.copy');
  const code = figure.querySelector('code');
  let timer;
  button.hidden = false;
  button.setAttribute('aria-label', `Copy: ${code.textContent.split('\n')[0]}`);
  button.addEventListener('click', async () => {
    let result = 'Copied';
    try {
      await navigator.clipboard.writeText(`${code.textContent}\n`);
    } catch {
      // Clipboard access can be blocked. Select the text for copying by hand.
      getSelection().selectAllChildren(code);
      result = 'Selected';
    }
    button.textContent = result;
    announcer.textContent = result;
    clearTimeout(timer);
    timer = setTimeout(() => { button.textContent = 'Copy'; announcer.textContent = ''; }, 2000);
  });
}
