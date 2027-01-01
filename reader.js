(() => {
  function openMode() {
    if (!/^#(pull|push)$/.test(location.hash)) return;
    const label = document.querySelector(location.hash);
    if (label) label.click();
  }
  openMode();
  window.addEventListener("hashchange", openMode);

  const tooltip = document.createElement('div');
  tooltip.className = 'readout';
  tooltip.hidden = true;
  tooltip.setAttribute('aria-hidden', 'true');
  document.body.append(tooltip);
  function hide() { tooltip.hidden = true; }
  function show({currentTarget: bar}) {
    const bounds = bar.getBoundingClientRect();
    tooltip.textContent = bar.dataset.tip;
    tooltip.hidden = false;
    tooltip.style.left = Math.max(8, Math.min(bounds.left, innerWidth - tooltip.offsetWidth - 8)) + 'px';
    const y = bounds.top - tooltip.offsetHeight - 6;
    tooltip.style.top = (y > 5 ? y : bounds.bottom + 5) + 'px';
  }
  for (const bar of document.querySelectorAll('.bar[data-tip]')) {
    for (const type of ['focus', 'pointerenter', 'click']) bar.addEventListener(type, show);
    for (const type of ['blur', 'pointerleave']) bar.addEventListener(type, hide);
  }
  window.addEventListener('scroll', hide, true);
  window.addEventListener('resize', hide);
  document.addEventListener('keydown', e => { if (e.key === 'Escape') hide(); });
  document.addEventListener('pointerdown', e => { if (!e.target.closest('.bar')) hide(); });

  if (!window.HTMLDialogElement) return;
  const dialog = document.createElement('dialog');
  dialog.className = 'viewer';
  dialog.setAttribute('aria-label', 'Diagram viewer');
  dialog.innerHTML = '<div class="tools"><button aria-label="Zoom out">−</button><button>Fit</button><button aria-label="Zoom in">+</button><button>Close</button></div><div class="canvas" tabindex="0"><img alt=""></div>';
  document.body.append(dialog);
  const panel = dialog.querySelector('.canvas'), img = dialog.querySelector('img');
  const [minus, fit, plus, close] = dialog.querySelectorAll('button');
  let scale = 1;
  function zoom(value) {
    const center = (panel.scrollLeft + panel.clientWidth / 2) / panel.scrollWidth;
    const middle = (panel.scrollTop + panel.clientHeight / 2) / panel.scrollHeight;
    scale = Math.min(6, Math.max(1, value));
    img.style.width = scale * 100 + '%';
    panel.scrollLeft = center * panel.scrollWidth - panel.clientWidth / 2;
    panel.scrollTop = middle * panel.scrollHeight - panel.clientHeight / 2;
  }
  minus.onclick = () => zoom(scale / 1.4);
  plus.onclick = () => zoom(scale * 1.4);
  fit.onclick = () => zoom(1);
  close.onclick = () => dialog.close();
  dialog.addEventListener('click', e => { if (e.target === dialog) dialog.close(); });
  for (const link of document.querySelectorAll('a.expand')) {
    link.addEventListener('click', e => {
      if (e.ctrlKey || e.metaKey || e.shiftKey || e.altKey) return;
      e.preventDefault();
      img.src = link.href;
      img.alt = link.closest('figure').querySelector('img').alt;
      dialog.showModal();
      zoom(Math.max(1, 900 / panel.clientWidth));
      panel.scrollTo(0, 0);
    });
  }
})();
