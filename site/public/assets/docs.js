(function () {
  // On a phone the navigation starts closed, so the page starts with its content.
  if (matchMedia("(max-width: 860px)").matches) {
    document.querySelectorAll(".side details").forEach(function (d) { d.open = false; });
  }
  var current = document.querySelector('.side a[aria-current="page"]');
  var side = document.querySelector(".side");
  if (current && side) side.scrollTop = current.offsetTop - side.clientHeight / 2;

  var filter = document.getElementById("filter");
  if (!filter) return;
  filter.addEventListener("input", function () {
    var wanted = filter.value.trim().toLowerCase().replace(/[\s_]/g, "");
    document.querySelectorAll("[data-name]").forEach(function (row) {
      row.hidden = row.dataset.name.replace(/_/g, "").indexOf(wanted) === -1;
    });
  });
})();
