(() => {
  const canvas = document.getElementById("bg");
  if (!canvas) return;

  /** Full-sky canvas planets + click/hover nav only on `/` (inner pages use the DOM toolbar). */
  function isHomeSky() {
    try {
      const p = window.location.pathname;
      return p === "/" || p === "";
    } catch {
      return false;
    }
  }

  function cosmicNavEnabled() {
    return isHomeSky();
  }

  const ctx = canvas.getContext("2d");
  const reduced =
    window.matchMedia?.("(prefers-reduced-motion: reduce)").matches ?? false;

  let w = 0;
  let h = 0;
  let dpr = 1;
  let mx = 0;
  let my = 0;
  let targetMx = 0;
  let targetMy = 0;
  let raf = 0;
  let running = false;
  let animT = 0;
  let hoverProjectHref = null;
  const particles = [];
  const planets = [];
  const meteors = [];

  const boImage = new Image();
  boImage.decoding = "async";
  boImage.addEventListener("load", () => {
    if (reduced) redrawStaticScene();
  });
  boImage.src = "/bo-face-256.webp";

  const ACCENT = { r: 196, g: 165, b: 116 };
  const LINE_DIST = 118;
  const LINE_DIST_SQ = LINE_DIST * LINE_DIST;

  function resize() {
    dpr = Math.min(window.devicePixelRatio || 1, 2);
    w = window.innerWidth;
    h = window.innerHeight;
    canvas.width = Math.floor(w * dpr);
    canvas.height = Math.floor(h * dpr);
    canvas.style.width = `${w}px`;
    canvas.style.height = `${h}px`;
    ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
    initParticles();
    initPlanets();
    meteors.length = 0;
  }

  function initParticles() {
    particles.length = 0;
    const area = w * h;
    const n = reduced
      ? 0
      : Math.min(95, Math.max(36, Math.floor(area / 18000)));
    for (let i = 0; i < n; i++) {
      particles.push({
        x: Math.random() * w,
        y: Math.random() * h,
        vx: (Math.random() - 0.5) * 0.35,
        vy: (Math.random() - 0.5) * 0.35,
        r: Math.random() * 1.2 + 0.6,
      });
    }
  }

  function drawAurora(t) {
    const g1 = ctx.createRadialGradient(
      w * 0.2 + Math.sin(t * 0.00022) * w * 0.15,
      h * 0.35 + Math.cos(t * 0.00018) * h * 0.12,
      0,
      w * 0.35,
      h * 0.4,
      Math.max(w, h) * 0.55
    );
    g1.addColorStop(0, "rgba(55, 42, 78, 0.45)");
    g1.addColorStop(0.45, "rgba(18, 22, 38, 0.2)");
    g1.addColorStop(1, "rgba(12, 12, 14, 0)");
    ctx.fillStyle = g1;
    ctx.fillRect(0, 0, w, h);

    const g2 = ctx.createRadialGradient(
      w * 0.85 + Math.cos(t * 0.00025) * w * 0.1,
      h * 0.65 + Math.sin(t * 0.0002) * h * 0.1,
      0,
      w * 0.75,
      h * 0.55,
      Math.max(w, h) * 0.5
    );
    g2.addColorStop(0, "rgba(45, 62, 58, 0.35)");
    g2.addColorStop(0.5, "rgba(20, 28, 32, 0.12)");
    g2.addColorStop(1, "rgba(12, 12, 14, 0)");
    ctx.fillStyle = g2;
    ctx.fillRect(0, 0, w, h);

    const g3 = ctx.createRadialGradient(
      w * 0.5 + Math.sin(t * 0.00015 + 1) * w * 0.25,
      h * 0.15 + Math.cos(t * 0.00012) * h * 0.08,
      0,
      w * 0.5,
      h * 0.2,
      w * 0.4
    );
    g3.addColorStop(0, `rgba(${ACCENT.r}, ${ACCENT.g}, ${ACCENT.b}, 0.08)`);
    g3.addColorStop(1, "rgba(12, 12, 14, 0)");
    ctx.fillStyle = g3;
    ctx.fillRect(0, 0, w, h);
  }

  function drawStaticAurora() {
    drawAurora(0);
  }

  function redrawStaticScene() {
    if (!reduced) return;
    ctx.fillStyle = "#0a0a0c";
    ctx.fillRect(0, 0, w, h);
    drawStaticAurora();
    drawPlanets(0);
  }

  function initPlanets() {
    planets.length = 0;
    if (!isHomeSky()) return;

    const s = Math.min(w, h);
    const small = w < 520;
    /* Short landscape (and squat portrait) — park planets in side gutters
       so they don't collide with the centered planet-guide copy. */
    const short = h < 500;
    const landscape = w > h && short;
    const driftScale = short ? 0.35 : 1;

    /* Project planet order matches the planet-guide list:
       Health → Travel → Books → Volleyball → Career → Education → Writing → Finance.
       Gambling is listed in the guide and has no canvas planet. decorA is Bo (photo, label only). */
    const layout = landscape
      ? {
          decorA: { relX: 0.07, relY: 0.22, r: 0.055 },
          health: { relX: 0.08, relY: 0.72, r: 0.032 },
          travel: { relX: 0.92, relY: 0.55, r: 0.03 },
          books: { relX: 0.1, relY: 0.9, r: 0.026 },
          volleyball: { relX: 0.93, relY: 0.2, r: 0.04 },
          career: { relX: 0.9, relY: 0.85, r: 0.028 },
          education: { relX: 0.08, relY: 0.38, r: 0.024 },
          writing: { relX: 0.06, relY: 0.48, r: 0.024 },
          finance: { relX: 0.93, relY: 0.38, r: 0.025 },
        }
      : short
        ? {
            decorA: { relX: 0.08, relY: 0.16, r: small ? 0.05 : 0.06 },
            health: { relX: 0.12, relY: 0.78, r: small ? 0.032 : 0.038 },
            travel: { relX: 0.88, relY: 0.42, r: small ? 0.03 : 0.034 },
            books: { relX: 0.22, relY: 0.9, r: small ? 0.026 : 0.028 },
            volleyball: { relX: 0.9, relY: 0.14, r: small ? 0.038 : 0.045 },
            career: { relX: 0.86, relY: 0.82, r: small ? 0.028 : 0.032 },
            education: { relX: 0.08, relY: 0.36, r: small ? 0.024 : 0.026 },
            writing: { relX: 0.1, relY: 0.48, r: small ? 0.024 : 0.026 },
            finance: { relX: 0.88, relY: 0.63, r: small ? 0.024 : 0.026 },
          }
        : small
          ? {
              /* Narrow portrait: decor up top; project planets across the lower sky under the guide. */
              decorA: { relX: 0.08, relY: 0.03, r: 0.056 },
              /* 360px guide is tall; larger disks still clear 44px below the list. */
              health: { relX: 0.16, relY: 0.78, r: 0.042 },
              travel: { relX: 0.82, relY: 0.72, r: 0.04 },
              books: { relX: 0.38, relY: 0.88, r: 0.038 },
              volleyball: { relX: 0.9, relY: 0.11, r: 0.044 },
              career: { relX: 0.72, relY: 0.86, r: 0.038 },
              education: { relX: 0.28, relY: 0.8, r: 0.038 },
              writing: { relX: 0.55, relY: 0.78, r: 0.038 },
              finance: { relX: 0.15, relY: 0.91, r: 0.038 },
            }
          : {
              decorA: { relX: 0.1, relY: 0.2, r: 0.085 },
              health: { relX: 0.18, relY: 0.68, r: 0.046 },
              travel: { relX: 0.62, relY: 0.22, r: 0.04 },
              books: { relX: 0.32, relY: 0.72, r: 0.028 },
              volleyball: { relX: 0.88, relY: 0.28, r: 0.055 },
              career: { relX: 0.82, relY: 0.7, r: 0.036 },
              education: { relX: 0.4, relY: 0.62, r: 0.03 },
              writing: { relX: 0.52, relY: 0.78, r: 0.03 },
              finance: { relX: 0.88, relY: 0.5, r: 0.032 },
            };

    planets.push({
      relX: layout.decorA.relX,
      relY: layout.decorA.relY,
      r: s * layout.decorA.r,
      drift: s * 0.012 * driftScale,
      phase: 1.7,
      ring: false,
      core: [120, 90, 140],
      edge: [55, 38, 72],
      rim: [180, 160, 210],
      label: "Bo",
      image: boImage,
    });
    planets.push({
      relX: layout.health.relX,
      relY: layout.health.relY,
      r: s * layout.health.r,
      drift: s * 0.01 * driftScale,
      phase: 3.2,
      ring: false,
      core: [90, 135, 122],
      edge: [36, 62, 56],
      rim: [145, 198, 182],
      href: "https://health.skylerkaufman.com/",
      label: "Health",
    });
    planets.push({
      relX: layout.travel.relX,
      relY: layout.travel.relY,
      r: s * layout.travel.r,
      drift: s * 0.011 * driftScale,
      phase: 0.8,
      ring: false,
      core: [106, 116, 180],
      edge: [48, 56, 92],
      rim: [162, 174, 228],
      href: "https://travel.skylerkaufman.com/",
      label: "Travel",
    });
    planets.push({
      relX: layout.books.relX,
      relY: layout.books.relY,
      r: s * layout.books.r,
      drift: s * 0.008 * driftScale,
      phase: 5.2,
      ring: false,
      core: [140, 105, 70],
      edge: [72, 48, 32],
      rim: [210, 175, 130],
      href: "https://books.skylerkaufman.com/",
      label: "Books",
    });
    planets.push({
      relX: layout.volleyball.relX,
      relY: layout.volleyball.relY,
      r: s * layout.volleyball.r,
      drift: s * 0.009 * driftScale,
      phase: 4.1,
      ring: true,
      tilt: 0.42,
      core: [70, 95, 118],
      edge: [28, 42, 52],
      rim: [130, 165, 188],
      href: "https://volleyball.skylerkaufman.com/",
      label: "Volleyball",
    });
    planets.push({
      relX: layout.career.relX,
      relY: layout.career.relY,
      r: s * layout.career.r,
      drift: s * 0.009 * driftScale,
      phase: 2.4,
      ring: false,
      core: [70, 130, 125],
      edge: [28, 62, 58],
      rim: [140, 205, 195],
      href: "https://career.skylerkaufman.com/",
      label: "Career",
    });
    planets.push({
      relX: layout.education.relX,
      relY: layout.education.relY,
      r: s * layout.education.r,
      drift: s * 0.008 * driftScale,
      phase: 3.6,
      ring: false,
      core: [92, 118, 150],
      edge: [36, 52, 78],
      rim: [168, 196, 220],
      href: "https://education.skylerkaufman.com/",
      label: "Education",
    });
    planets.push({
      relX: layout.writing.relX,
      relY: layout.writing.relY,
      r: s * layout.writing.r,
      drift: s * 0.008 * driftScale,
      phase: 1.1,
      ring: false,
      core: [155, 140, 110],
      edge: [72, 62, 48],
      rim: [220, 205, 170],
      href: "https://writing.skylerkaufman.com/",
      label: "Writing",
    });
    planets.push({
      relX: layout.finance.relX,
      relY: layout.finance.relY,
      r: s * layout.finance.r,
      drift: s * 0.008 * driftScale,
      phase: 4.7,
      ring: false,
      core: [112, 142, 92],
      edge: [48, 66, 38],
      rim: [176, 206, 152],
      href: "https://finance.skylerkaufman.com/",
      label: "Finance",
    });

    adjustPlanetsForOcclusion();
  }

  function planetCenter(p, t) {
    const time = reduced ? 0 : t * 0.00012;
    const ox = Math.sin(time + p.phase) * p.drift;
    const oy = Math.cos(time * 0.85 + p.phase * 0.7) * p.drift * 0.6;
    return { cx: p.relX * w + ox, cy: p.relY * h + oy };
  }

  const MIN_PLANET_OUTSIDE_PX = 44;

  function pointInRect(px, py, rect) {
    return (
      px >= rect.left &&
      px <= rect.right &&
      py >= rect.top &&
      py <= rect.bottom
    );
  }

  function distPointToRect(px, py, rect) {
    const dx = Math.max(rect.left - px, 0, px - rect.right);
    const dy = Math.max(rect.top - py, 0, py - rect.bottom);
    return Math.hypot(dx, dy);
  }

  /** Max distance from copy bounds for on-disk pixels outside the wrap (clickable sky). */
  function planetOutsideExtent(cx, cy, r, rect) {
    let maxOutside = 0;
    const steps = 64;
    for (let i = 0; i < steps; i++) {
      const a = (i / steps) * Math.PI * 2;
      for (const frac of [1, 0.75, 0.5, 0.35]) {
        const px = cx + Math.cos(a) * r * frac;
        const py = cy + Math.sin(a) * r * frac;
        if (pointInRect(px, py, rect)) continue;
        maxOutside = Math.max(maxOutside, distPointToRect(px, py, rect));
      }
    }
    return maxOutside;
  }

  function escapeDirFromWrap(cx, cy, rect) {
    if (pointInRect(cx, cy, rect)) {
      const dLeft = cx - rect.left;
      const dRight = rect.right - cx;
      const dTop = cy - rect.top;
      const dBottom = rect.bottom - cy;
      const min = Math.min(dLeft, dRight, dTop, dBottom);
      if (min === dLeft) return { dirX: -1, dirY: 0 };
      if (min === dRight) return { dirX: 1, dirY: 0 };
      if (min === dTop) return { dirX: 0, dirY: -1 };
      return { dirX: 0, dirY: 1 };
    }
    const rcx = (rect.left + rect.right) * 0.5;
    const rcy = (rect.top + rect.bottom) * 0.5;
    let dirX = cx - rcx;
    let dirY = cy - rcy;
    let len = Math.hypot(dirX, dirY);
    if (len < 1) {
      dirX = cx - w * 0.5;
      dirY = cy - h * 0.5;
      len = Math.hypot(dirX, dirY) || 1;
    }
    return { dirX: dirX / len, dirY: dirY / len };
  }

  function getCopyOcclusionRect() {
    const nodes = document.querySelectorAll(
      "main.wrap .eyebrow, main.wrap h1, main.wrap .lede, main.wrap .planet-guide"
    );
    if (!nodes.length) {
      const wrap = document.querySelector("main.wrap");
      return wrap ? wrap.getBoundingClientRect() : null;
    }
    let left = Infinity;
    let top = Infinity;
    let right = -Infinity;
    let bottom = -Infinity;
    nodes.forEach((el) => {
      const b = el.getBoundingClientRect();
      if (b.width < 1 && b.height < 1) return;
      left = Math.min(left, b.left);
      top = Math.min(top, b.top);
      right = Math.max(right, b.right);
      bottom = Math.max(bottom, b.bottom);
    });
    const pad = 6;
    return {
      left: left - pad,
      top: top - pad,
      right: right + pad,
      bottom: bottom + pad,
    };
  }

  function adjustPlanetsForOcclusion() {
    const rect = getCopyOcclusionRect();
    if (!rect || !planets.length) return;
    const margin = 0.035;
    const baseStep = Math.min(w, h) * 0.014;

    for (const p of planets) {
      if (!p.href) continue;

      const originX = p.relX;
      const originY = p.relY;
      let { cx, cy } = planetCenter(p, 0);
      let bestExtent = planetOutsideExtent(cx, cy, p.r, rect);
      let bestX = p.relX;
      let bestY = p.relY;

      const tryDirs = [];
      tryDirs.push(escapeDirFromWrap(cx, cy, rect));
      for (const a of [0, Math.PI / 4, Math.PI / 2, (3 * Math.PI) / 4, Math.PI]) {
        tryDirs.push({ dirX: Math.cos(a), dirY: Math.sin(a) });
      }

      for (const { dirX, dirY } of tryDirs) {
        p.relX = originX;
        p.relY = originY;

        for (let n = 0; n < 120; n++) {
          const step = baseStep * (1 + Math.floor(n / 40) * 0.35);
          p.relX += (dirX * step) / w;
          p.relY += (dirY * step) / h;
          p.relX = Math.min(1 - margin, Math.max(margin, p.relX));
          p.relY = Math.min(1 - margin, Math.max(margin, p.relY));
          ({ cx, cy } = planetCenter(p, 0));
          const ext = planetOutsideExtent(cx, cy, p.r, rect);
          if (ext > bestExtent) {
            bestExtent = ext;
            bestX = p.relX;
            bestY = p.relY;
          }
          if (ext >= MIN_PLANET_OUTSIDE_PX) break;
        }

        if (bestExtent >= MIN_PLANET_OUTSIDE_PX) break;
      }

      p.relX = bestX;
      p.relY = bestY;
    }
  }

  function projectPlanetAt(clientX, clientY) {
    const t = reduced ? 0 : animT;
    for (const p of planets) {
      if (!p.href) continue;
      const { cx, cy } = planetCenter(p, t);
      const hitR = p.r * 1.38;
      const dx = clientX - cx;
      const dy = clientY - cy;
      if (dx * dx + dy * dy <= hitR * hitR) return p;
    }
    return null;
  }

  function drawPlanets(t) {
    for (const p of planets) {
      const { cx, cy } = planetCenter(p, t);

      if (p.href && hoverProjectHref === p.href) {
        ctx.strokeStyle = `rgba(${ACCENT.r}, ${ACCENT.g}, ${ACCENT.b}, 0.45)`;
        ctx.lineWidth = 1.5;
        ctx.beginPath();
        ctx.arc(cx, cy, p.r * 1.22, 0, Math.PI * 2);
        ctx.stroke();
      }

      const body = ctx.createRadialGradient(
        cx - p.r * 0.35,
        cy - p.r * 0.35,
        0,
        cx,
        cy,
        p.r
      );
      body.addColorStop(
        0,
        `rgba(${p.core[0]}, ${p.core[1]}, ${p.core[2]}, 0.95)`
      );
      body.addColorStop(
        0.55,
        `rgba(${p.edge[0]}, ${p.edge[1]}, ${p.edge[2]}, 0.88)`
      );
      body.addColorStop(
        1,
        `rgba(${p.edge[0] * 0.5}, ${p.edge[1] * 0.5}, ${p.edge[2] * 0.5}, 0)`
      );
      ctx.fillStyle = body;
      ctx.beginPath();
      ctx.arc(cx, cy, p.r, 0, Math.PI * 2);
      ctx.fill();

      if (p.image && p.image.complete && p.image.naturalWidth) {
        ctx.save();
        ctx.beginPath();
        ctx.arc(cx, cy, p.r, 0, Math.PI * 2);
        ctx.clip();
        ctx.drawImage(p.image, cx - p.r, cy - p.r, p.r * 2, p.r * 2);
        const shade = ctx.createRadialGradient(
          cx - p.r * 0.35,
          cy - p.r * 0.35,
          p.r * 0.2,
          cx,
          cy,
          p.r
        );
        shade.addColorStop(0, "rgba(255,255,255,0.1)");
        shade.addColorStop(0.6, "rgba(0,0,0,0)");
        shade.addColorStop(1, "rgba(0,0,0,0.38)");
        ctx.fillStyle = shade;
        ctx.fillRect(cx - p.r, cy - p.r, p.r * 2, p.r * 2);
        ctx.restore();
        ctx.strokeStyle = `rgba(${p.rim[0]}, ${p.rim[1]}, ${p.rim[2]}, 0.55)`;
        ctx.lineWidth = 1.5;
        ctx.beginPath();
        ctx.arc(cx, cy, p.r, 0, Math.PI * 2);
        ctx.stroke();
      }

      const limb = ctx.createRadialGradient(cx, cy, p.r * 0.65, cx, cy, p.r * 1.35);
      limb.addColorStop(0, "rgba(255,255,255,0)");
      limb.addColorStop(
        0.88,
        `rgba(${p.rim[0]}, ${p.rim[1]}, ${p.rim[2]}, 0.22)`
      );
      limb.addColorStop(1, "rgba(0,0,0,0)");
      ctx.fillStyle = limb;
      ctx.beginPath();
      ctx.arc(cx, cy, p.r * 1.2, 0, Math.PI * 2);
      ctx.fill();

      if (p.ring) {
        ctx.save();
        ctx.translate(cx, cy);
        ctx.rotate(p.tilt);
        ctx.scale(1, 0.22);
        ctx.strokeStyle = `rgba(${p.rim[0]}, ${p.rim[1]}, ${p.rim[2]}, 0.35)`;
        ctx.lineWidth = p.r * 0.09;
        ctx.beginPath();
        ctx.arc(0, 0, p.r * 1.55, 0, Math.PI * 2);
        ctx.stroke();
        ctx.strokeStyle = `rgba(255,255,255,0.06)`;
        ctx.lineWidth = p.r * 0.04;
        ctx.beginPath();
        ctx.arc(0, 0, p.r * 1.42, 0.2, Math.PI - 0.2);
        ctx.stroke();
        ctx.restore();
      }

      ctx.fillStyle = `rgba(${ACCENT.r}, ${ACCENT.g}, ${ACCENT.b}, 0.12)`;
      ctx.beginPath();
      ctx.arc(cx - p.r * 0.2, cy - p.r * 0.25, p.r * 0.12, 0, Math.PI * 2);
      ctx.fill();

      if (p.label) {
        ctx.save();
        ctx.font = "600 10px system-ui, -apple-system, sans-serif";
        ctx.textAlign = "center";
        ctx.textBaseline = "top";
        const labelBright = hoverProjectHref === p.href;
        ctx.fillStyle = labelBright
          ? `rgba(${ACCENT.r}, ${ACCENT.g}, ${ACCENT.b}, 0.95)`
          : `rgba(${ACCENT.r}, ${ACCENT.g}, ${ACCENT.b}, 0.72)`;
        ctx.fillText(p.label.toUpperCase(), cx, cy + p.r + 10);
        ctx.restore();
      }
    }
  }

  function spawnMeteor() {
    const fromTop = Math.random() > 0.28;
    let x;
    let y;
    let vx;
    let vy;
    const speed = 11 + Math.random() * 14;

    if (fromTop) {
      x = Math.random() * (w + 160) - 80;
      y = -30 - Math.random() * 120;
      const spread = 0.35 + Math.random() * 0.55;
      vx = Math.cos(spread) * speed;
      vy = Math.sin(spread) * speed;
    } else {
      x = -40 - Math.random() * 100;
      y = Math.random() * h * 0.55;
      vx = speed * (0.85 + Math.random() * 0.2);
      vy = 2 + Math.random() * 5;
    }

    meteors.push({
      x,
      y,
      vx,
      vy,
      life: 1,
      len: 70 + Math.random() * 100,
    });
  }

  function stepMeteors() {
    if (Math.random() < 0.007) spawnMeteor();

    for (let i = meteors.length - 1; i >= 0; i--) {
      const m = meteors[i];
      m.x += m.vx;
      m.y += m.vy;
      m.life -= 0.014;
      if (m.life <= 0 || m.x > w + 120 || m.y > h + 120) {
        meteors.splice(i, 1);
      }
    }
  }

  function drawMeteors() {
    for (const m of meteors) {
      const spd = Math.hypot(m.vx, m.vy) || 1;
      const nx = -m.vx / spd;
      const ny = -m.vy / spd;
      const tail = m.len * Math.max(0.15, m.life);
      const x1 = m.x;
      const y1 = m.y;
      const x0 = x1 + nx * tail;
      const y0 = y1 + ny * tail;

      const g = ctx.createLinearGradient(x0, y0, x1, y1);
      g.addColorStop(0, "rgba(255,255,255,0)");
      g.addColorStop(0.55, `rgba(${ACCENT.r}, ${ACCENT.g}, ${ACCENT.b}, ${0.15 * m.life})`);
      g.addColorStop(0.92, `rgba(230,235,255,${0.55 * m.life})`);
      g.addColorStop(1, `rgba(255,255,255,${0.95 * m.life})`);

      ctx.strokeStyle = g;
      ctx.lineWidth = 1.1 + m.life * 0.8;
      ctx.lineCap = "round";
      ctx.beginPath();
      ctx.moveTo(x0, y0);
      ctx.lineTo(x1, y1);
      ctx.stroke();

      ctx.fillStyle = `rgba(255,255,255,${0.55 * m.life})`;
      ctx.beginPath();
      ctx.arc(x1, y1, 1.1 + m.life, 0, Math.PI * 2);
      ctx.fill();
    }
  }

  function stepParticles() {
    const influence = 140;
    const influenceSq = influence * influence;

    for (const p of particles) {
      const dx = p.x - mx;
      const dy = p.y - my;
      const dsq = dx * dx + dy * dy;
      if (dsq < influenceSq && dsq > 1) {
        const d = Math.sqrt(dsq);
        const f = ((influence - d) / influence) * 0.08;
        p.vx += (dx / d) * f;
        p.vy += (dy / d) * f;
      }

      p.x += p.vx;
      p.y += p.vy;
      p.vx *= 0.988;
      p.vy *= 0.988;

      const margin = 40;
      if (p.x < -margin) p.x = w + margin;
      if (p.x > w + margin) p.x = -margin;
      if (p.y < -margin) p.y = h + margin;
      if (p.y > h + margin) p.y = -margin;
    }
  }

  function drawNetwork() {
    const len = particles.length;
    for (let i = 0; i < len; i++) {
      for (let j = i + 1; j < len; j++) {
        const a = particles[i];
        const b = particles[j];
        const dx = a.x - b.x;
        const dy = a.y - b.y;
        const dsq = dx * dx + dy * dy;
        if (dsq > LINE_DIST_SQ) continue;
        const alpha = (1 - dsq / LINE_DIST_SQ) * 0.22;
        ctx.strokeStyle = `rgba(${ACCENT.r}, ${ACCENT.g}, ${ACCENT.b}, ${alpha})`;
        ctx.lineWidth = 0.6;
        ctx.beginPath();
        ctx.moveTo(a.x, a.y);
        ctx.lineTo(b.x, b.y);
        ctx.stroke();
      }
    }

    for (const p of particles) {
      const dx = p.x - mx;
      const dy = p.y - my;
      const glow = Math.min(1, 120 / (Math.sqrt(dx * dx + dy * dy) + 40));
      ctx.fillStyle = `rgba(${ACCENT.r}, ${ACCENT.g}, ${ACCENT.b}, ${0.35 + glow * 0.45})`;
      ctx.beginPath();
      ctx.arc(p.x, p.y, p.r, 0, Math.PI * 2);
      ctx.fill();
    }
  }

  function frame(t) {
    if (document.hidden) {
      running = false;
      raf = 0;
      return;
    }

    animT = t;

    mx += (targetMx - mx) * 0.06;
    my += (targetMy - my) * 0.06;

    ctx.fillStyle = "#0a0a0c";
    ctx.fillRect(0, 0, w, h);
    drawAurora(t);
    drawPlanets(t);
    stepParticles();
    drawNetwork();
    stepMeteors();
    drawMeteors();

    raf = requestAnimationFrame(frame);
  }

  function startLoop() {
    if (reduced || running) return;
    running = true;
    raf = requestAnimationFrame(frame);
  }

  function stopLoop() {
    running = false;
    if (raf) cancelAnimationFrame(raf);
    raf = 0;
  }

  function onMove(e) {
    targetMx = e.clientX;
    targetMy = e.clientY;
    if (!cosmicNavEnabled()) {
      if (hoverProjectHref !== null) {
        hoverProjectHref = null;
        document.body.style.cursor = "";
        if (reduced) redrawStaticScene();
      }
      return;
    }
    const hit = projectPlanetAt(e.clientX, e.clientY);
    const nextHref = hit?.href ?? null;
    if (nextHref !== hoverProjectHref) {
      hoverProjectHref = nextHref;
      document.body.style.cursor = nextHref ? "pointer" : "";
      if (reduced) redrawStaticScene();
    }
  }

  function onLeave() {
    targetMx = w * 0.5;
    targetMy = h * 0.5;
    hoverProjectHref = null;
    document.body.style.cursor = "";
  }

  function onClick(e) {
    if (!cosmicNavEnabled()) return;
    /* DOM links win over canvas planet hit-tests when they share space. */
    if (e.target instanceof Element && e.target.closest("a, button")) return;
    const hit = projectPlanetAt(e.clientX, e.clientY);
    if (hit?.href) {
      window.location.href = hit.href;
    }
  }

  window.addEventListener("resize", resize, { passive: true });
  window.addEventListener("pointermove", onMove, { passive: true });
  window.addEventListener("pointerleave", onLeave);
  window.addEventListener("click", onClick);

  resize();
  targetMx = mx = w * 0.5;
  targetMy = my = h * 0.5;

  if (reduced) {
    ctx.fillStyle = "#0a0a0c";
    ctx.fillRect(0, 0, w, h);
    drawStaticAurora();
    drawPlanets(0);
  } else {
    startLoop();
  }

  document.addEventListener("visibilitychange", () => {
    if (reduced) return;
    if (document.hidden) stopLoop();
    else startLoop();
  });

  window.__hubCosmicTestApi = {
    getProjectPlanets(t = 0) {
      return planets
        .filter((p) => p.href)
        .map((p) => {
          const { cx, cy } = planetCenter(p, t);
          return {
            label: p.label,
            href: p.href,
            cx,
            cy,
            r: p.r,
            hitR: p.r * 1.38,
          };
        });
    },
    getWrapRect() {
      const r = getCopyOcclusionRect();
      if (!r) return null;
      return {
        left: r.left,
        top: r.top,
        right: r.right,
        bottom: r.bottom,
        width: r.right - r.left,
        height: r.bottom - r.top,
      };
    },
    minOutsidePx: MIN_PLANET_OUTSIDE_PX,
  };
})();
