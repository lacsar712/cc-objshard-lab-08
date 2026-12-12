window.OS = {
  tokenKey: "objshard_token",
  getToken() {
    try { return sessionStorage.getItem(this.tokenKey) || ""; } catch (_) { return ""; }
  },
  setToken(token) {
    try {
      if (token) sessionStorage.setItem(this.tokenKey, token);
      else sessionStorage.removeItem(this.tokenKey);
    } catch (_) {}
  },
  headers(extra) {
    const h = Object.assign({}, extra || {});
    const token = this.getToken();
    if (token) h["X-Objshard-Token"] = token;
    return h;
  },
  wireChrome() {
    const btn = document.getElementById("btn-logout");
    if (btn && !btn.dataset.bound) {
      btn.dataset.bound = "1";
      btn.onclick = async () => {
        try { await this.post("/api/logout", {}); } catch (_) {}
        this.setToken("");
        location.href = "/login";
      };
    }
    document.querySelectorAll("nav.os-top a").forEach((a) => {
      const href = a.getAttribute("href") || "";
      if (location.pathname.endsWith(href)) a.classList.add("active");
    });
  },
  chipForStatus(st) {
    const s = String(st || "");
    if (["缺口", "摘要不符", "尺寸越界", "已中止", "已过期", "失败", "草稿", "影子"].some((x) => s.indexOf(x) >= 0)) {
      return '<span class="chip warn">' + s + "</span>";
    }
    if (["已签发", "已合并", "已核对", "已完成", "策略生效", "待出站"].some((x) => s.indexOf(x) >= 0)) {
      return '<span class="chip ok">' + s + "</span>";
    }
    return '<span class="chip">' + s + "</span>";
  },
  async renderDraftGuard(elId) {
    const el = document.getElementById(elId);
    if (!el) return;
    try {
      const g = await this.get("/api/draft/guard");
      const draftLine = (g.draft_codes || []).length
        ? '<p class="guard-warn">草稿禁入桶：' + g.draft_codes.map((c) => '<span class="chip warn">' + c + "</span>").join("") +
          '（未转正前不可建立分片会话、不可签发出站票据）</p>'
        : '<p class="guard-ok"><span class="chip ok">当前无草稿桶</span></p>';
      const shardLine = '<p>可分片正式桶（<strong>' + g.shardable_count + '</strong>）：' +
        (g.shardable_codes || []).map((c) => '<span class="chip ok">' + c + "</span>").join("") +
        ' <span class="muted">草稿桶不计入可分片范围</span></p>';
      const shadowLine = g.shadow_count
        ? '<p class="guard-warn">影子签发（<strong>' + g.shadow_count + '</strong>，不得作为正式出站凭证）：' +
          (g.shadow_signs || []).map((s) => '<span class="chip warn">' + (s.sign_no || "") + "←" + (s.bucket_code || "?") + "</span>").join("") +
          '</p><p class="muted">正式签发票数：' + g.formal_sign_count + " / 总签发：" + g.total_sign_count + "</p>"
        : '<p class="guard-ok"><span class="chip ok">无影子签发</span> 正式签发票数：' + g.formal_sign_count + "</p>";
      const rules = '<ul class="guard-rules">' + (g.blocked_actions || []).map((t) => "<li>" + t + "</li>").join("") + "</ul>";
      el.innerHTML = draftLine + shardLine + shadowLine + rules;
    } catch (err) {
      el.textContent = "门闩状态读取失败：" + (err.message || String(err));
    }
  },
  async boot(title) {
    this.wireChrome();
    let me = null;
    try { me = await this.get("/api/me"); } catch (_) { me = null; }
    if (!me || !me.user) { location.href = "/login"; return; }
    const banner = document.getElementById("session-banner");
    if (banner) banner.textContent = me.user.username + " · " + me.user.role + (title ? " · " + title : "");
    if (me.user.role !== "dispatcher") {
      document.querySelectorAll("[data-write-only]").forEach((el) => {
        el.style.opacity = "0.55";
        el.querySelectorAll("input,button,select,textarea").forEach((node) => { node.disabled = true; });
      });
    }
    this.renderChainHint();
  },
  renderChainHint() {
    const box = document.getElementById("triage-hint");
    if (!box) return;
    this.get("/api/gate/triage").then((data) => {
      if (!data.items || !data.items.length) {
        box.innerHTML = '<span class="chip ok">当前无阻断提示</span>';
        return;
      }
      box.innerHTML = "<p class=\"muted\">共 " + data.count + " 条</p><ul>" +
        data.items.slice(0, 12).map((item) => "<li>" + this.chipForStatus(item.kind) + " " + item.ref + " · " + item.text + "</li>").join("") +
        "</ul>";
    }).catch((err) => { box.textContent = err.message || String(err); });
  },
  renderReadiness(el, readiness) {
    if (!el || !readiness) return;
    el.innerHTML = "<p>" + (readiness.summary_zh || "") + "</p>" + (readiness.checks || []).map((item) =>
      '<div class="chip ' + (item.ok ? "ok" : "warn") + '">' + item.title + (item.ok ? " 可继续" : " 阻断") + "</div> <span class=\"muted\">" + item.detail + "</span><br/>"
    ).join("");
  },
  async get(url) {
    const r = await fetch(url, { credentials: "same-origin", headers: this.headers() });
    if (r.status === 401) { this.setToken(""); location.href = "/login"; throw new Error("未登录"); }
    return r.json();
  },
  async post(url, body) {
    const r = await fetch(url, {
      method: "POST",
      credentials: "same-origin",
      headers: this.headers({ "Content-Type": "application/json" }),
      body: JSON.stringify(body || {})
    });
    const data = await r.json().catch(() => ({}));
    if (!r.ok) throw new Error(data.error || data.reason || ("HTTP " + r.status));
    return data;
  },
  async api(method, url, body) {
    if (method === "GET") return this.get(url);
    const data = await this.post(url, body);
    if (data.token) this.setToken(data.token);
    return data;
  },
  renderTable(el, rows, prefer) {
    if (!el) return;
    if (!rows || !rows.length) { el.innerHTML = "<p class=\"muted\">暂无数据</p>"; return; }
    const keys = prefer && prefer.length ? [...new Set([...prefer, ...Object.keys(rows[0])])] : Object.keys(rows[0]);
    el.innerHTML = "<table><thead><tr>" + keys.map((key) => "<th>" + key + "</th>").join("") + "</tr></thead><tbody>" +
      rows.map((row) => {
        const trCls = row.is_draft ? ' class="row-draft"' : (row.is_shadow ? ' class="row-shadow"' : "");
        return "<tr" + trCls + ">" + keys.map((key) => {
          if (key === "status") return "<td>" + OS.chipForStatus(row[key]) + "</td>";
          if (key === "is_draft" || key === "shardable" || key === "is_shadow") {
            return "<td>" + (row[key] ? '<span class="chip warn">是</span>' : '<span class="chip ok">否</span>') + "</td>";
          }
          if (key === "entry_hint" || key === "shadow_reason") {
            return row[key] ? '<td class="muted">' + row[key] + "</td>" : "<td></td>";
          }
          if (key === "bucket_code" && row.is_shadow) {
            return '<td><span class="chip warn">' + (row[key] ?? "") + "</span></td>";
          }
          return "<td>" + (row[key] ?? "") + "</td>";
        }).join("") + "</tr>";
      }).join("") + "</tbody></table>";
  },
  flash(msg, err) {
    const bar = document.getElementById("flash-bar");
    if (!bar) { alert(msg); return; }
    bar.classList.remove("hidden");
    bar.classList.toggle("err", !!err);
    bar.textContent = String(msg && msg.message ? msg.message : msg);
  }
};
OS.wireChrome();
