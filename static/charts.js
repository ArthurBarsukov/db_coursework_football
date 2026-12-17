"use strict";
/* Мінімальні лінійні графіки на canvas без сторонніх бібліотек.
   drawChart(canvas, {series:[{values, color, width, axis:'right'?}], yMax, yMaxRight, threshold, thresholdAxis,
                      minPoints, xLeft, xRight, unitRight}) */
function drawChart(canvas, opts) {
  const dpr = window.devicePixelRatio || 1;
  const width = canvas.clientWidth || 600, height = canvas.clientHeight || 180;
  canvas.width = Math.round(width * dpr); canvas.height = Math.round(height * dpr);
  const ctx = canvas.getContext('2d');
  ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
  ctx.clearRect(0, 0, width, height);
  const hasRight = opts.series.some(s => s.axis === 'right');
  const pad = {l: 44, r: hasRight ? 48 : 10, t: 10, b: 20};
  const w = width - pad.l - pad.r, h = height - pad.t - pad.b;
  const maxOf = right => Math.max(0, ...opts.series.filter(s => (s.axis === 'right') === right)
    .flatMap(s => s.values.filter(v => v != null)),
    (opts.threshold && (opts.thresholdAxis === 'right') === right) ? opts.threshold : 0);
  const topL = opts.yMax || niceMax(maxOf(false) || 1);
  const topR = opts.yMaxRight || niceMax(maxOf(true) || 1);
  const count = Math.max(2, ...opts.series.map(s => s.values.length), opts.minPoints || 0);
  ctx.font = '11px Segoe UI, Arial, sans-serif';
  ctx.strokeStyle = '#e3e9e1'; ctx.fillStyle = '#69776e'; ctx.lineWidth = 1;
  for (let i = 0; i <= 4; i++) {
    const y = pad.t + h - h * i / 4;
    ctx.beginPath(); ctx.moveTo(pad.l, y); ctx.lineTo(width - pad.r, y); ctx.stroke();
    ctx.textAlign = 'right'; ctx.fillStyle = '#69776e'; ctx.fillText(fmt(topL * i / 4), pad.l - 6, y + 4);
    if (hasRight) { ctx.textAlign = 'left'; ctx.fillStyle = '#a23b2e'; ctx.fillText(fmt(topR * i / 4) + (opts.unitRight || ''), width - pad.r + 6, y + 4); }
  }
  ctx.fillStyle = '#69776e'; ctx.textAlign = 'left';
  ctx.fillText(opts.xLeft || '1', pad.l, height - 4);
  ctx.textAlign = 'right';
  ctx.fillText(opts.xRight || String(count), pad.l + w, height - 4);
  const x = i => pad.l + (count === 1 ? 0 : w * i / (count - 1));
  const yAt = (v, right) => { const top = right ? topR : topL; return pad.t + h - h * Math.min(v, top) / top; };
  if (opts.threshold) {
    const right = opts.thresholdAxis === 'right', ty = yAt(opts.threshold, right);
    ctx.strokeStyle = '#c0392b'; ctx.setLineDash([5, 4]);
    ctx.beginPath(); ctx.moveTo(pad.l, ty); ctx.lineTo(width - pad.r, ty); ctx.stroke();
    ctx.setLineDash([]); ctx.fillStyle = '#c0392b'; ctx.textAlign = 'left';
    ctx.fillText(`${opts.threshold} мс`, pad.l + 4, ty - pad.t < 14 ? ty + 12 : ty - 4);
  }
  // Нові точки малюємо праворуч: короткі ряди притискаємо до правого краю.
  for (const s of opts.series) {
    const right = s.axis === 'right', offset = count - s.values.length;
    ctx.strokeStyle = s.color; ctx.lineWidth = s.width || 2; ctx.beginPath();
    let started = false;
    s.values.forEach((v, i) => {
      if (v == null) { started = false; return; }
      const px = x(i + (opts.alignRight ? offset : 0)), py = yAt(v, right);
      if (!started) { ctx.moveTo(px, py); started = true; } else ctx.lineTo(px, py);
    });
    ctx.stroke();
  }
}
function niceMax(v) {
  const p = Math.pow(10, Math.floor(Math.log10(v)));
  for (const m of [1, 2, 5, 10]) if (v <= m * p) return m * p;
  return 10 * p;
}
function fmt(v) { return v >= 1000 ? `${(v / 1000).toFixed(v % 1000 ? 1 : 0)}k` : String(Math.round(v * 10) / 10); }
