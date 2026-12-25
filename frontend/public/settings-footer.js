(function () {
  "use strict";

  function apiBase() {
    var h = window.location.hostname;
    if (h === "localhost" || h === "127.0.0.1") return "http://localhost:8000";
    return window.location.origin;
  }

  function headers() {
    var t = localStorage.getItem("trademanthan_token") || "";
    return { "Content-Type": "application/json", Authorization: "Bearer " + t };
  }

  function $(id) {
    return document.getElementById(id);
  }

  function setStatus(text) {
    var el = $("footerMsgStatus");
    if (el) el.textContent = text || "";
  }

  function fill(messages) {
    for (var i = 1; i <= 4; i++) {
      var input = $("footerMsg" + i);
      if (input) input.value = (messages && messages[i - 1]) || "";
    }
  }

  function collect() {
    var out = [];
    for (var i = 1; i <= 4; i++) {
      var input = $("footerMsg" + i);
      out.push(input ? String(input.value || "").trim() : "");
    }
    return out;
  }

  async function load() {
    if (!$("footerMsg1")) return;
    var res = await fetch(apiBase() + "/api/footer-messages", { cache: "no-store" });
    if (!res.ok) {
      setStatus("Could not load footer messages.");
      return;
    }
    var data = await res.json();
    fill(data.messages || []);
  }

  async function save() {
    var res = await fetch(apiBase() + "/api/footer-messages", {
      method: "PUT",
      headers: headers(),
      body: JSON.stringify({ messages: collect() }),
    });
    var data = await res.json().catch(function () {
      return {};
    });
    if (!res.ok) {
      setStatus(data.detail || "Save failed");
      return;
    }
    fill(data.messages || collect());
    setStatus("Footer messages saved.");
    if (window.TradeWithCTOFooter && window.TradeWithCTOFooter.refresh) {
      window.TradeWithCTOFooter.refresh();
    }
  }

  document.addEventListener("DOMContentLoaded", function () {
    load().catch(function () {
      setStatus("Could not load footer messages.");
    });
    var btn = $("footerMsgSave");
    if (btn) {
      btn.addEventListener("click", function () {
        save().catch(function (e) {
          setStatus(String(e));
        });
      });
    }
  });
})();
