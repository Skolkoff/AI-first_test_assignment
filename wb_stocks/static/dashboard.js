const page = document.body;
let updated = false;

async function updateDashboard() {
  const view = page.dataset.view;
  if (document.hidden || page.dataset.archived === "true" || view === "settings") return;
  if (document.activeElement?.closest(".filters") || document.querySelector("details[open]")) return;
  // Preserve filtered results and anything the user is reading lower on the page.
  if (location.search.match(/[?&](q|issue_type|page)=/) || window.scrollY > 24) return;
  try {
    const response = await fetch("/status", { cache: "no-store" });
    if (!response.ok) return;
    const status = await response.json();
    const changed = view === "notifications"
      ? String(status.notification) !== page.dataset.notification
      : status.id !== (page.dataset.lastId || null) ||
        status.status !== page.dataset.lastStatus || String(status.attempt) !== page.dataset.attempt;
    if (changed) {
      updated = true;
      location.reload();
    }
  } catch {
    // The local service may be restarting. Try again on the next poll.
  }
}

setInterval(() => {
  if (!updated) void updateDashboard();
}, 3000);
