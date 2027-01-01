const groups = document.querySelectorAll('nav details');

function closeOtherGroups(event) {
  for (const group of groups) {
    if (!group.contains(event.target)) group.open = false;
  }
}

document.addEventListener('click', closeOtherGroups);
document.addEventListener('focusin', closeOtherGroups);
document.addEventListener('keydown', event => {
  if (event.key !== 'Escape') return;
  for (const group of groups) {
    if (!group.open) continue;
    group.open = false;
    group.querySelector('summary').focus();
  }
});
