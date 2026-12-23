/* Новогоднее настроение: падающий снег и изредка пролетающий Санта с
   оленями. Только украшение:
   - не перехватывает мышь (pointer-events: none) и скрыт от экранных
     читалок (aria-hidden);
   - лёгкий: один <canvas>, до 70 снежинок, ~30 кадров/с, в фоновой
     вкладке не рисует; Санта — CSS-анимация transform раз в 1,5–3 мин;
   - работает с 1 декабря по 15 января; при «уменьшить движение» в ОС
     снега вдвое меньше и он медленнее; выключить — в консоли браузера
     localStorage.setItem('newyear_off', '1') и обновить страницу.
   Тот же файл лежит в DWH Load Monitor (static/newyear.js). */
(function () {
  'use strict';

  var now = new Date();
  var month = now.getMonth();          // 0 — январь, 11 — декабрь
  var inSeason = month === 11 || (month === 0 && now.getDate() <= 15);

  if (!inSeason || window.__newyearStarted) { return; }

  try {
    if (localStorage.getItem('newyear_off') === '1') { return; }
  } catch (e) { /* приватный режим — просто показываем */ }

  // «Уменьшить движение» в корпоративной Windows (отключённые анимации,
  // RDP) часто включено по умолчанию, а не выбрано человеком — не
  // выключаем совсем, а делаем тише: снега вдвое меньше и он медленнее
  var calm = !!(window.matchMedia &&
      window.matchMedia('(prefers-reduced-motion: reduce)').matches);

  window.__newyearStarted = true;

  var Z = 2147483000;                  // поверх всего, но мышь проходит насквозь
  var FRAME_MS = 33;                   // ~30 кадров/с
  var MAX_FLAKES = calm ? 35 : 70;
  var SPEED = calm ? 0.6 : 1;

  function start() {
    // ------------------------------------------------------------ снег
    var canvas = document.createElement('canvas');
    canvas.setAttribute('aria-hidden', 'true');
    canvas.style.cssText =
      'position:fixed;inset:0;width:100%;height:100%;pointer-events:none;' +
      'z-index:' + Z + ';';
    document.body.appendChild(canvas);

    var ctx = canvas.getContext('2d');

    if (!ctx) { return; }

    var w = 0, h = 0, flakes = [];

    function flake(anywhere) {
      return {
        x: Math.random() * w,
        y: anywhere ? Math.random() * h : -5,
        r: 0.8 + Math.random() * 2.2,
        vy: (0.35 + Math.random() * 0.8) * SPEED,  // пикс./кадр при 30 fps
        sway: Math.random() * Math.PI * 2,
        swaySpeed: 0.01 + Math.random() * 0.02,
        swayAmp: 0.3 + Math.random() * 0.6,
      };
    }

    function resize() {
      // плотность 1:1 — для снежинок резкость Retina не нужна, а так легче
      w = canvas.width = window.innerWidth;
      h = canvas.height = window.innerHeight;
      var want = Math.min(MAX_FLAKES, Math.round(w * h / 22000));

      while (flakes.length < want) { flakes.push(flake(true)); }
      flakes.length = want;
    }

    var resizeTimer = null;
    window.addEventListener('resize', function () {
      clearTimeout(resizeTimer);
      resizeTimer = setTimeout(resize, 200);
    });
    resize();

    var last = 0, running = false;

    function draw(t) {
      if (!running) { return; }
      requestAnimationFrame(draw);

      if (t - last < FRAME_MS) { return; }

      var k = last ? Math.min((t - last) / FRAME_MS, 3) : 1;
      last = t;

      ctx.clearRect(0, 0, w, h);
      ctx.beginPath();

      for (var i = 0; i < flakes.length; i++) {
        var f = flakes[i];
        f.sway += f.swaySpeed * k;
        f.y += f.vy * k;
        f.x += Math.sin(f.sway) * f.swayAmp * k;

        if (f.y > h + 5) {
          flakes[i] = f = flake(false);
        }
        if (f.x < -5) { f.x = w + 5; } else if (f.x > w + 5) { f.x = -5; }

        ctx.moveTo(f.x + f.r, f.y);
        ctx.arc(f.x, f.y, f.r, 0, Math.PI * 2);
      }

      // белые с голубой каймой — видно и на тёмной, и на светлой теме
      ctx.fillStyle = 'rgba(255,255,255,0.85)';
      ctx.fill();
      ctx.lineWidth = 0.6;
      ctx.strokeStyle = 'rgba(110,140,185,0.45)';
      ctx.stroke();
    }

    function setRunning(on) {
      if (on === running) { return; }
      running = on;

      if (on) {
        last = 0;
        requestAnimationFrame(draw);
      } else {
        ctx.clearRect(0, 0, w, h);
      }
    }

    document.addEventListener('visibilitychange', function () {
      setRunning(!document.hidden);
    });
    setRunning(!document.hidden);

    // ------------------------------------------------------------ Санта
    var style = document.createElement('style');
    style.textContent =
      '@keyframes ny-fly{from{transform:translateX(0)}' +
      'to{transform:translateX(calc(-100vw - 260px))}}' +
      '@keyframes ny-bob{0%,100%{transform:translateY(0)}' +
      '50%{transform:translateY(-7px)}}' +
      '.ny-santa{position:fixed;left:100vw;pointer-events:none;' +
      'user-select:none;z-index:' + Z + ';white-space:nowrap;' +
      'font-size:26px;line-height:1;opacity:.92;' +
      'animation:ny-fly 16s linear forwards;will-change:transform;' +
      'filter:drop-shadow(0 1px 2px rgba(0,0,0,.35))}' +
      '.ny-santa>span{display:inline-block;' +
      'animation:ny-bob 1.6s ease-in-out infinite}' +
      '.ny-santa .ny-sleigh{position:relative;margin-left:4px}' +
      '.ny-santa .ny-claus{position:absolute;left:4px;top:-12px;' +
      'font-size:20px}';
    document.head.appendChild(style);

    function flyBy() {
      if (!document.hidden) {
        var el = document.createElement('div');
        el.className = 'ny-santa';
        el.setAttribute('aria-hidden', 'true');
        el.style.top = (4 + Math.random() * 14) + 'vh';
        // летит справа налево: впереди олени, за ними сани с Сантой
        el.innerHTML =
          '<span>\uD83E\uDD8C\uD83E\uDD8C\uD83E\uDD8C' +
          '<span class="ny-sleigh">\uD83D\uDEF7' +
          '<span class="ny-claus">\uD83C\uDF85</span></span></span>';
        el.addEventListener('animationend', function (ev) {
          if (ev.animationName === 'ny-fly' && el.parentNode) {
            el.parentNode.removeChild(el);
          }
        });
        document.body.appendChild(el);
      }

      setTimeout(flyBy, (90 + Math.random() * 90) * 1000);
    }

    setTimeout(flyBy, (20 + Math.random() * 20) * 1000);
  }

  if (document.body) {
    start();
  } else {
    document.addEventListener('DOMContentLoaded', start);
  }
})();
