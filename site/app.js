(() => {
  "use strict";

  const DATA_URL = "./data/mart_oss_quadrant.json";
  const PAGE_SIZE = 15;
  const CUTOFF = 0.8;

  const SEGMENT_ORDER = [
    "Hyper-Growth",
    "Viral Spotlight",
    "Silent Utility",
    "Niche / Emerging",
  ];

  const SEGMENT_COLORS = {
    "Hyper-Growth": { bg: "rgba(76, 139, 245, 0.62)", border: "rgba(147, 197, 253, 0.95)", badge: "badge-hyper" },
    "Viral Spotlight": { bg: "rgba(245, 158, 11, 0.60)", border: "rgba(252, 211, 77, 0.95)", badge: "badge-viral" },
    "Silent Utility": { bg: "rgba(16, 185, 129, 0.60)", border: "rgba(110, 231, 183, 0.95)", badge: "badge-silent" },
    "Niche / Emerging": { bg: "rgba(148, 163, 184, 0.45)", border: "rgba(203, 213, 225, 0.8)", badge: "badge-niche" },
  };

  const state = {
    rows: [],
    filtered: [],
    sortKey: "daily_stars",
    sortDir: "desc",
    page: 1,
    bubbleChart: null,
    barChart: null,
  };

  const el = {
    errorBanner: document.getElementById("errorBanner"),
    dataBadge: document.getElementById("dataBadge"),
    updatedAt: document.getElementById("updatedAt"),
    filterDate: document.getElementById("filterDate"),
    filterLang: document.getElementById("filterLang"),
    filterNewborn: document.getElementById("filterNewborn"),
    filterSegment: document.getElementById("filterSegment"),
    resetBtn: document.getElementById("resetBtn"),
    kpiStars: document.getElementById("kpiStars"),
    kpiTotal: document.getElementById("kpiTotal"),
    kpiHyper: document.getElementById("kpiHyper"),
    kpiNewbornSub: document.getElementById("kpiNewbornSub"),
    kpiEnrichRate: document.getElementById("kpiEnrichRate"),
    tableBody: document.getElementById("tableBody"),
    tableCount: document.getElementById("tableCount"),
    pageInfo: document.getElementById("pageInfo"),
    prevPage: document.getElementById("prevPage"),
    nextPage: document.getElementById("nextPage"),
  };

  const cutoffPlugin = {
    id: "chaossCutoffLines",
    afterDatasetsDraw(chart) {
      const { ctx, chartArea, scales } = chart;
      if (!chartArea || !scales.x || !scales.y) return;

      const xPos = scales.x.getPixelForValue(CUTOFF);
      const yPos = scales.y.getPixelForValue(CUTOFF);

      ctx.save();
      ctx.strokeStyle = "rgba(244, 114, 114, 0.72)";
      ctx.lineWidth = 2;
      ctx.setLineDash([6, 4]);

      if (xPos >= chartArea.left && xPos <= chartArea.right) {
        ctx.beginPath();
        ctx.moveTo(xPos, chartArea.top);
        ctx.lineTo(xPos, chartArea.bottom);
        ctx.stroke();
      }
      if (yPos >= chartArea.top && yPos <= chartArea.bottom) {
        ctx.beginPath();
        ctx.moveTo(chartArea.left, yPos);
        ctx.lineTo(chartArea.right, yPos);
        ctx.stroke();
      }

      ctx.setLineDash([]);
      ctx.font = "600 11px -apple-system, BlinkMacSystemFont, sans-serif";
      ctx.fillStyle = "rgba(230, 233, 239, 0.55)";
      ctx.textAlign = "right";
      ctx.fillText("Hyper-Growth", chartArea.right - 6, chartArea.top + 14);
      ctx.fillText("Viral Spotlight", chartArea.right - 6, chartArea.bottom - 8);
      ctx.textAlign = "left";
      ctx.fillText("Silent Utility", chartArea.left + 6, chartArea.top + 14);
      ctx.fillText("Niche / Emerging", chartArea.left + 6, chartArea.bottom - 8);
      ctx.restore();
    },
  };

  function populateSelect(selectEl, options, defaultValue, includeAll = true) {
    selectEl.innerHTML = "";
    if (includeAll) {
      const opt = document.createElement("option");
      opt.value = "all";
      opt.textContent = "すべて";
      selectEl.appendChild(opt);
    }
    for (const item of options) {
      const opt = document.createElement("option");
      opt.value = item.value;
      opt.textContent = item.label;
      selectEl.appendChild(opt);
    }
    if (defaultValue !== undefined) {
      selectEl.value = defaultValue;
    }
  }

  function formatNumber(val, decimals = 0) {
    return val.toLocaleString("en-US", {
      minimumFractionDigits: decimals,
      maximumFractionDigits: decimals,
    });
  }

  function applyFilters() {
    const dateVal = el.filterDate.value;
    const langVal = el.filterLang.value;
    const newbornVal = el.filterNewborn.value;
    const segVal = el.filterSegment.value;

    state.filtered = state.rows.filter((r) => {
      if (dateVal !== "all" && r.target_date !== dateVal) return false;
      if (langVal === "__null__" && r.primary_language !== null) return false;
      if (langVal !== "all" && langVal !== "__null__" && r.primary_language !== langVal) return false;
      if (newbornVal !== "all" && String(Boolean(r.is_newborn_buzz)) !== newbornVal) return false;
      if (segVal !== "all" && r.quadrant_segment !== segVal) return false;
      return true;
    });

    state.page = 1;
    sortRows();
    renderAll();
  }

  function sortRows() {
    const { sortKey, sortDir } = state;
    const factor = sortDir === "asc" ? 1 : -1;

    state.filtered.sort((a, b) => {
      const va = a[sortKey];
      const vb = b[sortKey];
      if (va === vb) return 0;
      if (va === null || va === undefined) return 1;
      if (vb === null || vb === undefined) return -1;
      if (typeof va === "number" && typeof vb === "number") {
        return (va - vb) * factor;
      }
      if (typeof va === "boolean" && typeof vb === "boolean") {
        return (Number(va) - Number(vb)) * factor;
      }
      return String(va).localeCompare(String(vb)) * factor;
    });
  }

  function renderKpis() {
    const rows = state.filtered;
    const total = rows.length;
    const sumStars = rows.reduce((acc, r) => acc + Number(r.daily_stars || 0), 0);
    const hyperCount = rows.filter((r) => r.quadrant_segment === "Hyper-Growth").length;
    const newbornCount = rows.filter((r) => r.is_newborn_buzz).length;
    const enrichedCount = rows.filter((r) => r.primary_language !== null && r.primary_language !== "").length;
    const enrichRate = total > 0 ? (enrichedCount / total) * 100 : 0;

    el.kpiStars.textContent = formatNumber(sumStars);
    el.kpiTotal.textContent = formatNumber(total);
    el.kpiHyper.textContent = formatNumber(hyperCount);
    el.kpiNewbornSub.textContent = `is_newborn_buzz = true: ${formatNumber(newbornCount)} 件`;
    el.kpiEnrichRate.textContent = total > 0 ? `${enrichRate.toFixed(1)}%` : "-";
  }

  function renderBubbleChart() {
    const ctx = document.getElementById("bubbleChart");
    const maxStars = state.filtered.reduce((max, r) => Math.max(max, Number(r.daily_stars || 0)), 1);

    const datasets = SEGMENT_ORDER.map((seg) => {
      const colors = SEGMENT_COLORS[seg];
      const data = state.filtered
        .filter((r) => r.quadrant_segment === seg)
        .map((r) => ({
          x: Number(r.attention_velocity),
          y: Number(r.engagement_depth),
          r: Math.max(4, Math.min(22, 4 + Math.sqrt(Number(r.daily_stars || 0) / maxStars) * 18)),
          raw: r,
        }));

      return {
        label: seg,
        data,
        backgroundColor: colors.bg,
        borderColor: colors.border,
        borderWidth: 1,
      };
    });

    if (state.bubbleChart) {
      state.bubbleChart.data.datasets = datasets;
      state.bubbleChart.update();
      return;
    }

    state.bubbleChart = new Chart(ctx, {
      type: "bubble",
      data: { datasets },
      plugins: [cutoffPlugin],
      options: {
        responsive: true,
        maintainAspectRatio: false,
        scales: {
          x: {
            title: { display: true, text: "attention_velocity", color: "#9aa3b2" },
            min: -0.02,
            max: 1.02,
            ticks: { color: "#9aa3b2" },
            grid: { color: "rgba(154, 163, 178, 0.12)" },
          },
          y: {
            title: { display: true, text: "engagement_depth", color: "#9aa3b2" },
            min: -0.02,
            max: 1.05,
            ticks: { color: "#9aa3b2" },
            grid: { color: "rgba(154, 163, 178, 0.12)" },
          },
        },
        plugins: {
          legend: {
            position: "top",
            labels: { color: "#e6e9ef", boxWidth: 12 },
          },
          tooltip: {
            callbacks: {
              label(context) {
                const r = context.raw.raw;
                return [
                  `${r.repo_name} (${r.quadrant_segment})`,
                  `Stars: ${r.daily_stars} | Forks: ${r.daily_forks} | Issues: ${r.daily_issues} | PRs: ${r.daily_prs}`,
                  `Lang: ${r.primary_language ?? "null"} | Att: ${r.attention_velocity} | Eng: ${r.engagement_depth}`,
                ];
              },
            },
          },
        },
      },
    });
  }

  function renderBarChart() {
    const ctx = document.getElementById("barChart");
    const stats = new Map();

    for (const r of state.filtered) {
      const key = r.primary_language ? r.primary_language : "(null)";
      const entry = stats.get(key) || { sumEng: 0, sumStars: 0, count: 0 };
      entry.sumEng += Number(r.engagement_depth || 0);
      entry.sumStars += Number(r.daily_stars || 0);
      entry.count += 1;
      stats.set(key, entry);
    }

    const sorted = Array.from(stats.entries()).sort((a, b) => b[1].count - a[1].count);
    const top = sorted.slice(0, 8);
    const rest = sorted.slice(8);
    if (rest.length > 0) {
      const restEntry = rest.reduce(
        (acc, [, v]) => ({
          sumEng: acc.sumEng + v.sumEng,
          sumStars: acc.sumStars + v.sumStars,
          count: acc.count + v.count,
        }),
        { sumEng: 0, sumStars: 0, count: 0 }
      );
      top.push(["その他", restEntry]);
    }

    top.sort((a, b) => b[1].sumEng / b[1].count - a[1].sumEng / a[1].count);

    const labels = top.map(([k]) => k);
    const values = top.map(([, v]) => Number((v.sumEng / v.count).toFixed(3)));
    const meta = top.map(([, v]) => v);
    const bgColors = labels.map((l) => (l === "その他" ? "rgba(148, 163, 184, 0.55)" : "rgba(76, 139, 245, 0.85)"));

    if (state.barChart) {
      state.barChart.data.labels = labels;
      state.barChart.data.datasets[0].data = values;
      state.barChart.data.datasets[0].backgroundColor = bgColors;
      state.barChart.data.datasets[0].meta = meta;
      state.barChart.update();
      return;
    }

    state.barChart = new Chart(ctx, {
      type: "bar",
      data: {
        labels,
        datasets: [
          {
            label: "engagement_depth (平均)",
            data: values,
            meta,
            backgroundColor: bgColors,
            borderRadius: 4,
          },
        ],
      },
      options: {
        indexAxis: "y",
        responsive: true,
        maintainAspectRatio: false,
        scales: {
          x: {
            beginAtZero: true,
            max: 1.0,
            ticks: { color: "#9aa3b2" },
            grid: { color: "rgba(154, 163, 178, 0.12)" },
          },
          y: {
            ticks: { color: "#e6e9ef" },
            grid: { display: false },
          },
        },
        plugins: {
          legend: {
            position: "top",
            labels: { color: "#e6e9ef", boxWidth: 12 },
          },
          tooltip: {
            callbacks: {
              label(context) {
                const entry = context.dataset.meta?.[context.dataIndex];
                if (!entry) return `${context.formattedValue}`;
                return `平均: ${context.formattedValue} | 件数: ${entry.count} | Stars: ${formatNumber(entry.sumStars)}`;
              },
            },
          },
        },
      },
    });
  }

  function renderTable() {
    const total = state.filtered.length;
    const totalPages = Math.max(1, Math.ceil(total / PAGE_SIZE));
    state.page = Math.min(state.page, totalPages);

    const startIdx = (state.page - 1) * PAGE_SIZE;
    const slice = state.filtered.slice(startIdx, startIdx + PAGE_SIZE);

    el.tableBody.innerHTML = "";
    if (slice.length === 0) {
      const tr = document.createElement("tr");
      const td = document.createElement("td");
      td.colSpan = 7;
      td.className = "muted";
      td.textContent = "条件に一致するレコードがありません。";
      tr.appendChild(td);
      el.tableBody.appendChild(tr);
    } else {
      slice.forEach((r, idx) => {
        const tr = document.createElement("tr");

        const tdRank = document.createElement("td");
        tdRank.className = "muted";
        tdRank.textContent = `${startIdx + idx + 1}.`;
        tr.appendChild(tdRank);

        const tdRepo = document.createElement("td");
        const link = document.createElement("a");
        link.className = "repo-link";
        link.href = `https://github.com/${encodeURIComponent(r.repo_name.split("/")[0] || "")}/${encodeURIComponent(r.repo_name.split("/")[1] || "")}`;
        link.target = "_blank";
        link.rel = "noopener noreferrer";
        link.textContent = r.repo_name;
        tdRepo.appendChild(link);
        tr.appendChild(tdRepo);

        const tdSeg = document.createElement("td");
        const segBadge = document.createElement("span");
        const segStyle = SEGMENT_COLORS[r.quadrant_segment]?.badge || "badge-niche";
        segBadge.className = `badge ${segStyle}`;
        segBadge.textContent = r.quadrant_segment;
        tdSeg.appendChild(segBadge);
        tr.appendChild(tdSeg);

        const tdLang = document.createElement("td");
        if (r.primary_language) {
          tdLang.textContent = r.primary_language;
        } else {
          tdLang.className = "muted";
          tdLang.textContent = "null";
        }
        tr.appendChild(tdLang);

        const tdTopics = document.createElement("td");
        tdTopics.className = "topics-cell";
        tdTopics.title = r.topics_display || "";
        tdTopics.textContent = r.topics_display || "null";
        tr.appendChild(tdTopics);

        const tdNewborn = document.createElement("td");
        tdNewborn.textContent = String(Boolean(r.is_newborn_buzz));
        if (!r.is_newborn_buzz) tdNewborn.className = "muted";
        tr.appendChild(tdNewborn);

        const tdStars = document.createElement("td");
        tdStars.className = "num";
        tdStars.textContent = formatNumber(Number(r.daily_stars || 0));
        tr.appendChild(tdStars);

        el.tableBody.appendChild(tr);
      });
    }

    const endIdx = Math.min(startIdx + slice.length, total);
    el.tableCount.textContent = `全 ${formatNumber(total)} 件（並び替え: ${state.sortKey} ${state.sortDir}）`;
    el.pageInfo.textContent = total > 0 ? `${startIdx + 1} - ${endIdx} / ${total}` : "0 / 0";
    el.prevPage.disabled = state.page <= 1;
    el.nextPage.disabled = state.page >= totalPages;
  }

  function renderAll() {
    renderKpis();
    renderBubbleChart();
    renderBarChart();
    renderTable();
  }

  function bindEvents() {
    for (const selectEl of [el.filterDate, el.filterLang, el.filterNewborn, el.filterSegment]) {
      selectEl.addEventListener("change", applyFilters);
    }

    el.resetBtn.addEventListener("click", () => {
      const latestDate = el.filterDate.options[1]?.value || "all";
      el.filterDate.value = latestDate;
      el.filterLang.value = "all";
      el.filterNewborn.value = "all";
      el.filterSegment.value = "all";
      state.sortKey = "daily_stars";
      state.sortDir = "desc";
      applyFilters();
    });

    el.prevPage.addEventListener("click", () => {
      if (state.page > 1) {
        state.page -= 1;
        renderTable();
      }
    });

    el.nextPage.addEventListener("click", () => {
      const totalPages = Math.max(1, Math.ceil(state.filtered.length / PAGE_SIZE));
      if (state.page < totalPages) {
        state.page += 1;
        renderTable();
      }
    });

    document.querySelectorAll("thead th.sortable").forEach((th) => {
      th.addEventListener("click", () => {
        const key = th.dataset.sort;
        if (!key) return;
        if (state.sortKey === key) {
          state.sortDir = state.sortDir === "desc" ? "asc" : "desc";
        } else {
          state.sortKey = key;
          state.sortDir = key === "repo_name" ? "asc" : "desc";
        }
        sortRows();
        renderTable();
      });
    });
  }

  async function init() {
    try {
      const res = await fetch(DATA_URL, { cache: "no-store" });
      if (!res.ok) throw new Error(`HTTP ${res.status} loading ${DATA_URL}`);
      const payload = await res.json();

      state.rows = Array.isArray(payload.rows) ? payload.rows : [];
      const meta = payload.meta || {};
      if (meta.source === "sample_snapshot") {
        el.dataBadge.textContent = "Sample Snapshot";
        el.dataBadge.className = "badge badge-sample";
      } else {
        el.dataBadge.textContent = "BigQuery Snapshot";
        el.dataBadge.className = "badge badge-silent";
      }
      el.updatedAt.textContent = meta.generated_at ? `Updated: ${meta.generated_at}` : "";

      const dates = Array.from(new Set(state.rows.map((r) => r.target_date))).sort().reverse();
      const langs = Array.from(new Set(state.rows.map((r) => r.primary_language).filter(Boolean))).sort();
      const langOptions = langs.map((l) => ({ value: l, label: l }));
      if (state.rows.some((r) => r.primary_language === null)) {
        langOptions.push({ value: "__null__", label: "(null)" });
      }

      populateSelect(el.filterDate, dates.map((d) => ({ value: d, label: d })), dates[0] || "all");
      populateSelect(el.filterLang, langOptions, "all");
      populateSelect(el.filterSegment, SEGMENT_ORDER.map((s) => ({ value: s, label: s })), "all");

      bindEvents();
      applyFilters();
    } catch (err) {
      el.errorBanner.hidden = false;
      el.errorBanner.textContent = `データの読み込みに失敗しました: ${err.message}`;
      el.updatedAt.textContent = "Error";
    }
  }

  document.addEventListener("DOMContentLoaded", init);
})();
