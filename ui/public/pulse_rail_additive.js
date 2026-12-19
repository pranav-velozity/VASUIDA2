/* ── VelOzity Pinpoint — Pulse rail v13 ──
   v13: Ink, not a colour block, in every layout: the rail's header is the orb, an eyebrow, a serif line
        and a hairline on white — the dark gradient is gone. Verb tiles sit on one equal grid. Briefing
        pills (CEO · COO · CFO; Warehouse for a partner) under the headline: tap one and the briefing
        renders in the rail from GET /pulse/briefing (data only, cached for the day); first visit of
        the day opens the rail on them. Page awareness for Operations, Pickups, the pricing desk,
        Reports & Insights and Quote Review, and the page travels with every question.
   v12: Conversational welcome is ink on the page, not a colour block — orb, eyebrow, headline, hairline.
   v11: Conversational is a chat canvas: a centred welcome (orb, briefing, composer, verb chips) until
        the first message, then a chat column that fills the page with the composer docked below.
   v10: Layout toggle right of the logo — Dashboard (rail folded), Half (rail takes half the screen),
        Conversational (rail is the whole page). Saved per person on the server (PUT /me/prefs,
        keyed on the Clerk user id); clients start on Dashboard, VelOzity staff on Half, until they
        choose. Dragging the handle still works and changes the view for the session only.
        Products page — its own eyebrow and verbs; a brand or SKU pinned from the page.
   v9: page detection for Supplier performance and Simulator by hash (they left the top nav).
   v8: Simulator page — request verbs through get_requests / request_options / pick_option, and a request pin.
   v6: Performance page — its own eyebrow, verbs that go through get_signals, and a supplier pin.
   Pulse moves from the bottom bar to a right-hand rail and speaks first: a briefing surface at
   the top (built from the Week Hub insights already fetched — no extra model call), four verb
   tiles for the page you are on, then the conversation, then the composer.

   Nothing functional is rebuilt. The existing #pulse-panel (chat, cards, tasks and meetings
   strips) and #pulse-bar (input, Pulse on/off, Spoken, voice pill and modes) are MOVED into the
   rail and restyled; every id, handler and module keeps working as before. The server switch
   PULSE_RAIL=off (read from GET /pulse/ui after sign-in) puts everything back in the bottom bar.

   Pinning: on Receiving Ops the ticked POs (and the supplier) are pinned; on Transit Movements
   the movement you open is. The pin is sent with every question as `pin`, so "these" and "it"
   mean what is on screen, and the verb tiles change to match.

   Sizes: the handle on the rail's left edge drags it; on release it snaps to Rail (380), Wide (560)
   or Focus (960, page dimmed behind — the full-conversation mode). Double-click the handle or
   Ctrl/Cmd+Shift+P for Focus; Esc, ✕ or the dim brings the rail back. Wide is remembered,
   Focus is not.

   Collapsed: a 48 px strip with the orb, the listening dot and the task count; your choice is
   remembered. Under 1300 px the open rail floats over the page instead of narrowing it.

   Test hook: window._pulseRail { state, setCollapsed, setSize, setPin, refresh, page } */
;(function () {
  'use strict';
  const BRAND = '#990033', MID = '#6E6E73', LIGHT = '#AEAEB2', DARK = '#1C1C1E', OK = '#1F7A4D', AMBER = '#B07000';
  const W = 380, WW = 560, WF = 960, WC = 48, OVERLAY_BELOW = 1300;
  const SIZES = { rail: W, wide: WW, focus: WF, half: 0, full: 0 };   // half / full are computed from the viewport
  const focusW = () => Math.min(WF, Math.max(WW, window.innerWidth - 80));
  const halfW = () => Math.max(W, Math.round(window.innerWidth / 2));
  const fullW = () => window.innerWidth;
  const sizeW = (sz) => sz === 'focus' ? focusW() : sz === 'half' ? halfW() : sz === 'full' ? fullW() : (SIZES[sz] || W);
  const LAYOUTS = ['dashboard', 'half', 'conversational'];
  const layoutOf = () => R.state.collapsed ? 'dashboard' : (R.state.size === 'full' ? 'conversational' : 'half');

  const css = `
    :root{--pr-w:${W}px;--pr-top:52px}
    /* Pages that nest their own .vo-wrap (Receiving, others) size it to 96vw; inside the narrowed main they must follow the main instead. */
    body.pr-on .vo-wrap{width:auto!important;max-width:none!important;margin:0!important;}
    body.pr-on main.vo-wrap{padding-right:calc(24px + var(--pr-w))!important;box-sizing:border-box;}
    body.pr-on main.vo-wrap .vo-wrap{padding-left:0!important;padding-right:0!important;}
    body.pr-on.pr-overlay main.vo-wrap{padding-right:calc(24px + ${WC}px)!important;}
    #pr-rail{position:fixed;top:var(--pr-top);right:0;bottom:0;width:var(--pr-w);box-sizing:border-box;z-index:45;background:#fff;border-left:.5px solid rgba(0,0,0,.1);display:flex;flex-direction:column;font-family:Inter,-apple-system,Segoe UI,Helvetica,Arial,sans-serif;color:${DARK};transition:width .2s ease;}
    body.pr-overlay #pr-rail:not(.collapsed){box-shadow:-16px 0 40px rgba(0,0,0,.12);}
    #pr-rail.hidden{display:none!important;}
    #pr-rail .pr-scroll{flex:1;min-height:0;overflow-y:auto;display:flex;flex-direction:column;gap:12px;padding:12px 12px 0;}
    #pr-rail .pr-scroll::-webkit-scrollbar{width:6px} #pr-rail .pr-scroll::-webkit-scrollbar-thumb{background:rgba(0,0,0,.12);border-radius:3px}
    /* briefing surface */
    .pr-surface{background:transparent;color:${DARK};border-radius:0;padding:6px 4px 10px;position:relative;flex:none;border-bottom:1px solid rgba(0,0,0,.08);}
    .pr-row{display:flex;align-items:center;gap:10px;position:relative}
    .pr-orb{width:40px;height:40px;border-radius:50%;position:relative;flex:none;cursor:pointer}
    .pr-orb .c{position:absolute;inset:9px;border-radius:50%;background:radial-gradient(circle at 35% 30%,#FF9BBB,#B8003F 55%,#4A0019);box-shadow:0 0 22px rgba(255,90,140,.6),inset -3px -4px 8px rgba(0,0,0,.35),inset 3px 3px 6px rgba(255,255,255,.35);animation:prBreathe 3.2s ease-in-out infinite}
    .pr-orb .r{position:absolute;inset:0;border-radius:50%;border:1.5px solid rgba(255,120,160,.55);animation:prRipple 3.2s ease-out infinite}
    .pr-orb .r.two{animation-delay:1.6s}
    .pr-orb.listening .c{box-shadow:0 0 30px rgba(255,120,160,.9),inset -3px -4px 8px rgba(0,0,0,.35),inset 3px 3px 6px rgba(255,255,255,.35)}
    .pr-orb.speaking .r{animation-duration:1.1s}
    @keyframes prBreathe{0%,100%{transform:scale(.92)}50%{transform:scale(1.08)}}
    @keyframes prRipple{0%{transform:scale(.6);opacity:.9}100%{transform:scale(1.35);opacity:0}}
    @media (prefers-reduced-motion:reduce){.pr-orb .c,.pr-orb .r{animation:none}}
    .pr-eyebrow{font-size:10px;letter-spacing:.14em;text-transform:uppercase;color:${MID};font-weight:600;flex:1;min-width:0;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
    .pr-spk{display:inline-flex;align-items:center;gap:6px;font-size:10.5px;color:${MID};cursor:pointer;user-select:none;flex:none}
    .pr-spk .sw{width:26px;height:15px;border-radius:8px;background:rgba(0,0,0,.14);position:relative;display:inline-block;transition:background .15s}
    .pr-spk .sw::after{content:'';position:absolute;top:2px;left:2px;width:11px;height:11px;border-radius:50%;background:#fff;transition:left .15s}
    .pr-spk.on .sw{background:${BRAND}} .pr-spk.on .sw::after{left:13px;background:#fff}
    .pr-fold{width:24px;height:24px;border-radius:7px;border:.5px solid rgba(0,0,0,.12);background:#fff;color:${MID};display:inline-flex;align-items:center;justify-content:center;cursor:pointer;padding:0;flex:none}
    .pr-fold svg{stroke:${MID}}
    .pr-head{font-family:'Instrument Serif',Georgia,'Times New Roman',serif;font-size:24px;line-height:1.14;letter-spacing:-.01em;margin:10px 0 2px;position:relative;cursor:pointer;color:${DARK}}
    .pr-head em{font-style:italic;color:${BRAND}}
    .pr-sub{font-size:12px;color:${MID};position:relative;margin-bottom:8px;cursor:pointer}
    .pr-sig{display:flex;align-items:center;gap:10px;padding:7px 0;border-top:.5px solid rgba(0,0,0,.07);font-size:12.5px;position:relative}
    .pr-sig .t{flex:1;min-width:0;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
    .pr-sig button{height:26px;padding:0 11px;border-radius:8px;border:.5px solid rgba(0,0,0,.14);background:#fff;color:${DARK};font:600 11px Inter,sans-serif;cursor:pointer;white-space:nowrap}
    .pr-sig button:hover{border-color:${BRAND};color:${BRAND}}
    /* briefing pills + the briefing itself */
    .pr-pills{display:flex;align-items:center;gap:6px;flex-wrap:wrap;position:relative;margin:2px 0 0}
    .pr-pill{height:28px;padding:0 13px;border-radius:14px;border:.5px solid rgba(0,0,0,.14);background:#fff;color:${DARK};font:500 12px Inter,sans-serif;cursor:pointer;display:inline-flex;align-items:center;gap:6px;white-space:nowrap}
    .pr-pill:hover{border-color:${BRAND};color:${BRAND}} .pr-pill.on{background:${DARK};border-color:${DARK};color:#fff}
    .pr-pill.on .d{width:6px;height:6px;border-radius:50%;background:${BRAND}}
    .pr-pills .x{margin-left:auto;font-size:11px;color:${LIGHT};cursor:pointer;background:none;border:0;padding:0 2px;font-family:inherit} .pr-pills .x:hover{color:${BRAND}}
    .pr-brief{flex:none;border:.5px solid rgba(0,0,0,.08);border-radius:14px;padding:4px 14px 6px;background:#fff;margin:10px 0 4px;position:relative}
    .pr-brief .h{display:flex;align-items:baseline;gap:8px;padding:8px 0 4px;font-size:10px;letter-spacing:.12em;text-transform:uppercase;color:${MID};font-weight:600}
    .pr-brief .h b{font-family:'Instrument Serif',Georgia,serif;font-size:17px;letter-spacing:0;text-transform:none;font-weight:400;color:${DARK}}
    .pr-brief .h small{margin-left:auto;font-weight:500;letter-spacing:0;text-transform:none;color:${LIGHT}} .pr-brief .h small a{color:${MID};cursor:pointer} .pr-brief .h small a:hover{color:${BRAND}}
    .pr-brief .c{font-size:10.5px;color:${MID};padding:8px 0 2px;border-top:.5px solid rgba(0,0,0,.07);font-weight:600;letter-spacing:.06em;text-transform:uppercase}
    .pr-brief .l{display:flex;align-items:flex-start;gap:10px;padding:8px 0;border-top:.5px solid rgba(0,0,0,.07);font-size:12.5px;line-height:1.45}
    .pr-brief .l:first-of-type,.pr-brief .c + .l{border-top:0}
    .pr-brief .l .pr-g{width:22px;height:22px;border-radius:7px;margin-top:1px}
    .pr-brief .l .t{flex:1;min-width:0} .pr-brief .l button{height:24px;padding:0 9px;border-radius:8px;border:.5px solid rgba(0,0,0,.14);background:#fff;color:${DARK};font:600 11px Inter,sans-serif;cursor:pointer;white-space:nowrap;flex:none;margin-top:1px}
    .pr-brief .l button:hover{border-color:${BRAND};color:${BRAND}}
    .pr-brief .empty{padding:14px 0 10px;font-size:12.5px;color:${MID};text-align:center}
    /* glass icon tiles */
    .pr-g{width:30px;height:30px;border-radius:9px;flex:none;display:inline-flex;align-items:center;justify-content:center;position:relative;box-shadow:0 4px 10px rgba(0,0,0,.25),inset 0 1px 0 rgba(255,255,255,.45),inset 0 -2px 4px rgba(0,0,0,.25)}
    .pr-g::before{content:'';position:absolute;inset:1px;border-radius:8px;background:linear-gradient(180deg,rgba(255,255,255,.35),rgba(255,255,255,0) 55%);pointer-events:none}
    .pr-g.rose{background:linear-gradient(145deg,#FF7FA6,#B8003F)} .pr-g.amber{background:linear-gradient(145deg,#FFD27A,#D98A00)} .pr-g.sea{background:linear-gradient(145deg,#7FD1FF,#0F6FB0)} .pr-g.mint{background:linear-gradient(145deg,#8FEBC2,#17885A)} .pr-g.ink{background:linear-gradient(145deg,#6B6B75,#1C1C1E)} .pr-g.red{background:linear-gradient(145deg,#FF9A8F,#B42318)}
    .pr-g svg{position:relative}
    /* verbs */
    .pr-verbs{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:8px;flex:none}
    #pr-rail:not(.collapsed).pr-w2 .pr-verbs{grid-template-columns:repeat(4,minmax(0,1fr))}
    .pr-verb{display:flex;flex-direction:column;align-items:flex-start;gap:9px;padding:11px 12px;border-radius:14px;border:.5px solid rgba(0,0,0,.08);background:#fff;cursor:pointer;text-align:left;color:${DARK};position:relative;font-family:inherit}
    .pr-verb:hover{border-color:rgba(153,0,51,.4);background:#FFF7F9}
    .pr-verb .pr-g{width:34px;height:34px;border-radius:11px}
    .pr-verb b{font-size:12.5px;font-weight:600;line-height:1.25} .pr-verb small{display:none}   /* icon + title only (19 Dec): the sub-line was words for words' sake */
    .pr-verb .n{position:absolute;top:10px;right:10px;min-width:20px;height:20px;border-radius:10px;background:${BRAND};color:#fff;font-size:11px;font-weight:600;display:inline-flex;align-items:center;justify-content:center;padding:0 6px}
    .pr-pin{display:flex;align-items:center;gap:10px;padding:8px 10px;border:.5px solid rgba(153,0,51,.3);background:#FFF7F9;border-radius:12px;font-size:12px;flex:none}
    .pr-pin b{font-weight:600} .pr-pin a{margin-left:auto;font-size:11px;color:${BRAND};cursor:pointer}
    .pr-minis{display:none}
    /* Tasks and Meetings as two icon buttons in the header, a count badge on each (19 Dec: off the tile row) */
    .pr-hm{display:inline-flex;align-items:center;gap:6px;flex:none;margin-left:4px}
    .pr-hm .pr-mini{position:relative;width:28px;height:28px;padding:0;border:0;border-radius:9px;background:none;justify-content:center;gap:0}
    .pr-hm .pr-mini .pr-g{width:26px;height:26px;border-radius:8px} .pr-hm .pr-mini:hover .pr-g{filter:brightness(1.06)}
    .pr-hm .pr-mini span:not(.pr-g){display:none}
    .pr-hm .pr-mini b{position:absolute;top:-5px;right:-6px;margin:0;min-width:16px;height:16px;border-radius:8px;background:#fff;color:${DARK};font-size:9.5px;font-weight:700;display:inline-flex;align-items:center;justify-content:center;padding:0 4px;border:.5px solid rgba(0,0,0,.12);box-shadow:0 1px 2px rgba(0,0,0,.12);line-height:1}
    .pr-hm .pr-mini b:empty,.pr-hm .pr-mini b.zero{display:none}
    .pr-spend{display:none!important;font-size:10.5px;color:${LIGHT};padding:0 2px;flex:none;cursor:default} .pr-spend b{color:${MID};font-weight:600} .pr-spend.show{display:block}
    body.pr-focus .pr-spend{padding:0 10px}
    .pr-mini{display:flex;align-items:center;gap:8px;padding:8px 10px;border:.5px solid rgba(0,0,0,.08);border-radius:12px;font-size:11px;color:${MID};cursor:pointer;background:#fff}
    .pr-mini:hover{border-color:rgba(153,0,51,.4)} .pr-mini b{color:${DARK};font-weight:600;margin-left:auto} .pr-mini .pr-g{width:22px;height:22px;border-radius:7px}
    /* the moved panel + bar */
    body.pr-on #pulse-panel{position:static!important;max-height:none!important;flex:1 1 auto!important;min-height:120px;border:0!important;border-radius:0!important;box-shadow:none!important;overflow:visible!important;display:flex!important;flex-direction:column;background:transparent!important;margin:0 -12px;padding:0 12px;}
    body.pr-on #pulse-panel .pulse-chat{padding:4px 0 10px!important;flex:1 1 auto;overflow:visible!important}
    body.pr-on #pulse-panel .pulse-msg{max-width:92%!important}
    body.pr-on #pulse-panel .pulse-suggestions{display:none!important}   /* the verb tiles replace the stock questions */
    body.pr-on #pulse-panel #pt-strip,body.pr-on #pulse-panel #pm-strip{margin:0 0 8px!important}
    body.pr-on #pulse-minimize{display:none!important}
    body.pr-on #pulse-bar{position:static!important;left:auto!important;right:auto!important;bottom:auto!important;width:auto!important;margin:0!important;border:0!important;border-top:.5px solid rgba(0,0,0,.08)!important;border-radius:0!important;box-shadow:none!important;padding:8px 12px 12px!important;display:none;flex-wrap:wrap;gap:8px!important;justify-content:flex-start!important;background:#fff!important;flex:none}
    body.pr-on #pulse-bar.visible{display:flex!important}
    body.pr-on #pulse-bar > svg,body.pr-on #pulse-bar .pulse-name,body.pr-on #pulse-bar .pulse-divider,body.pr-on #pulse-bar .pulse-quick{display:none!important}
    body.pr-on #pulse-bar #ptg-wrap{order:1;margin-right:auto} body.pr-on #pulse-bar #pa-spoken{order:2} body.pr-on #pulse-bar #pv-pill{order:3} body.pr-on #pulse-bar #pv-mode{order:4;margin-right:0}
    body.pr-on #pulse-bar #pulse-input-display{order:10;flex:1 1 200px!important;min-width:0!important;height:40px;border-radius:12px!important;padding:0 14px!important}
    body.pr-on #pulse-bar #pulse-open-btn{order:11;width:40px!important;height:40px!important;border-radius:12px!important}
    /* sizes: rail 380 · wide 560 · focus 960 (page dims behind) — the handle on the left edge drags between them */
    #pr-rail.dragging{transition:none!important} body.pr-dragging{user-select:none;cursor:ew-resize}
    .pr-handle{position:absolute;left:-14px;top:50%;transform:translateY(-50%);width:28px;height:64px;border-radius:14px;background:#fff;border:.5px solid rgba(0,0,0,.12);box-shadow:0 6px 18px rgba(0,0,0,.14);display:flex;flex-direction:column;align-items:center;justify-content:center;gap:4px;cursor:ew-resize;z-index:2;touch-action:none}
    .pr-handle i{display:block;width:3px;height:3px;border-radius:50%;background:${BRAND}}
    .pr-handle:hover{border-color:rgba(153,0,51,.4)} #pr-rail.collapsed .pr-handle{display:none}
    #pr-dim{position:fixed;left:0;right:0;bottom:0;top:var(--pr-top);background:rgba(20,8,12,.42);backdrop-filter:blur(1.5px);z-index:44;display:none}
    body.pr-focus #pr-dim{display:block} body.pr-focus.pr-on main.vo-wrap{padding-right:calc(24px + ${W}px)!important}
    body.pr-focus #pr-rail{box-shadow:-24px 0 60px rgba(0,0,0,.22)}
    body.pr-full.pr-on main.vo-wrap{visibility:hidden;padding-right:0!important}
    body.pr-full #pr-rail{border-left:0}
    body.pr-full #pr-rail .pr-handle{display:none}
    /* Conversational: Pulse is the page. Empty → a centred welcome (orb, briefing, composer, verb chips);
       with messages → a chat column that fills the page, composer docked at the bottom. */
    body.pr-full #pr-rail{justify-content:flex-start}
    body.pr-full #pr-rail .pr-scroll,body.pr-full #pr-rail #pulse-bar{max-width:min(1800px,90vw);width:100%!important;margin-left:auto!important;margin-right:auto!important;box-sizing:border-box;align-self:center}
    body.pr-full #pr-rail .pr-scroll{flex:1 1 auto;padding-top:0;gap:14px}
    body.pr-full .pr-surface{border-radius:0;margin:0;padding:12px 20px}
    body.pr-full .pr-snap{display:none!important}
    body.pr-full #pulse-panel .pulse-chat{min-height:120px;gap:14px!important}
    body.pr-full #pulse-panel .pulse-msg{font-size:14px!important;line-height:1.65!important;max-width:72%!important;padding:14px 18px!important}
    body.pr-full #pulse-bar{padding:10px 12px 18px!important}
    body.pr-full #pulse-bar #pulse-input-display{height:48px;font-size:13.5px!important;border-radius:14px!important;padding:0 18px!important}
    body.pr-full #pulse-bar #pulse-open-btn{width:48px!important;height:48px!important;border-radius:14px!important}
    body.pr-full .pr-close{display:inline-flex}
    body.pr-full #pr-rail.pr-empty{justify-content:flex-start;overflow-y:auto}   /* centred by auto margins, so a tall briefing scrolls instead of climbing under the header */
    body.pr-full #pr-rail.pr-empty .pr-scroll{margin-top:auto!important} body.pr-full #pr-rail.pr-empty #pulse-bar{margin-bottom:auto!important}
    body.pr-full #pr-rail.pr-empty .pr-scroll{flex:0 0 auto;max-width:min(1800px,90vw);gap:20px}
    body.pr-full #pr-rail.pr-empty #pulse-bar{max-width:min(1800px,90vw);order:1}
    body.pr-full #pr-rail.pr-empty .pr-surface{flex-direction:column;align-items:center;text-align:center;border-radius:0;padding:clamp(24px,5vh,56px) 0 clamp(18px,3vh,28px);gap:10px;background:transparent;color:${DARK};border-bottom:1px solid rgba(0,0,0,.08);box-shadow:none}
    body.pr-full #pr-rail.pr-empty .pr-head{font-weight:400}
    body.pr-full #pr-rail.pr-empty .pr-pills{order:4;justify-content:center;margin-top:4px} body.pr-full #pr-rail.pr-empty .pr-pills .x{margin-left:0}
    body.pr-full #pr-rail.pr-empty .pr-brief{order:5;max-width:720px;width:100%;margin:12px auto 0;text-align:left}
    :is(body.pr-focus,body.pr-full) #pr-rail:not(.pr-empty) .pr-brief{order:7;flex-basis:100%;margin:6px 0 0}
    body.pr-full #pr-rail.pr-empty .pr-surface .pr-orb{width:clamp(58px,7vh,84px);height:clamp(58px,7vh,84px);order:0} body.pr-full #pr-rail.pr-empty .pr-surface .pr-orb .c{inset:22%}
    body.pr-full #pr-rail.pr-empty .pr-eyebrow{max-width:none;order:1} body.pr-full #pr-rail.pr-empty .pr-head{font-size:clamp(32px,4vw,56px);white-space:normal;order:2;line-height:1.08;margin:2px 0 0}
    body.pr-full #pr-rail.pr-empty .pr-sub{display:block;font-size:clamp(14px,1.1vw,18px);max-width:720px;margin:6px auto 0;order:3}
    body.pr-full #pr-rail.pr-empty .pr-verb{padding:10px 18px 10px 10px} body.pr-full #pr-rail.pr-empty .pr-verb b{font-size:13.5px} body.pr-full #pr-rail.pr-empty .pr-verb .pr-g{width:30px;height:30px}
    body.pr-full #pr-rail.pr-empty #pulse-bar #pulse-input-display{height:56px;font-size:15px!important} body.pr-full #pr-rail.pr-empty #pulse-bar #pulse-open-btn{width:56px!important;height:56px!important}
    body.pr-full #pr-rail.pr-empty .pr-spk{order:6} body.pr-full #pr-rail.pr-empty .pr-hm{order:6} body.pr-full #pr-rail.pr-empty .pr-close{order:7;position:absolute;top:14px;right:14px}
    body.pr-full #pr-rail.pr-empty .pr-verbs{justify-content:center} body.pr-full #pr-rail.pr-empty .pr-minis{justify-content:center}
    body.pr-full #pr-rail.pr-empty #pulse-panel .pulse-chat{min-height:0;padding:0!important}
    body.pr-full #pr-rail.pr-empty .pr-spend{text-align:center}
    .pr-layout{display:none;align-items:center;gap:2px;margin-left:14px;padding:3px;background:#F5F5F7;border:.5px solid rgba(0,0,0,.06);border-radius:9px;flex:none}
    body.pr-on .pr-layout{display:inline-flex}
    .pr-layout button{width:30px;height:24px;border:0;border-radius:6px;background:transparent;color:${MID};cursor:pointer;display:inline-flex;align-items:center;justify-content:center;padding:0;font-family:inherit}
    .pr-layout button:hover{background:rgba(0,0,0,.05);color:${DARK}} .pr-layout button.on{background:#fff;color:${BRAND};box-shadow:0 1px 3px rgba(0,0,0,.12)}
    .pr-layout svg{width:15px;height:15px;display:block}
    @media(max-width:900px){.pr-layout{display:none!important}}
    .pr-snap{display:none;border:.5px solid rgba(0,0,0,.12);border-radius:8px;overflow:hidden;font-size:10.5px;flex:none}
    .pr-snap span{padding:4px 10px;color:${MID};cursor:pointer} .pr-snap span.on{background:${DARK};color:#fff;font-weight:600}
    .pr-close{display:none;width:26px;height:26px;border-radius:8px;border:.5px solid rgba(0,0,0,.14);background:#fff;color:${DARK};cursor:pointer;font-size:13px;flex:none;align-items:center;justify-content:center;padding:0}
    :is(body.pr-focus,body.pr-full) .pr-snap{display:inline-flex} :is(body.pr-focus,body.pr-full) .pr-close{display:inline-flex} :is(body.pr-focus,body.pr-full) .pr-fold{display:none}
    :is(body.pr-focus,body.pr-full) .pr-surface{border-radius:0;padding:10px 20px;margin:0 -12px;flex-direction:row;align-items:center;gap:14px;display:flex;flex-wrap:wrap}
    :is(body.pr-focus,body.pr-full) #pr-rail:not(.pr-empty) .pr-pills{order:6;flex-basis:100%;padding-top:6px}
    :is(body.pr-focus,body.pr-full) .pr-surface .pr-row{display:contents}
    :is(body.pr-focus,body.pr-full) .pr-surface .pr-orb{width:34px;height:34px;order:0} :is(body.pr-focus,body.pr-full) .pr-surface .pr-orb .c{inset:8px}
    :is(body.pr-focus,body.pr-full) .pr-eyebrow{flex:none;max-width:200px;order:1}
    :is(body.pr-focus,body.pr-full) .pr-head{font-size:19px;margin:0;white-space:nowrap;overflow:hidden;text-overflow:ellipsis;flex:1;min-width:0;order:2;position:relative}
    :is(body.pr-focus,body.pr-full) .pr-snap{order:3} :is(body.pr-focus,body.pr-full) .pr-spk{order:4} :is(body.pr-focus,body.pr-full) .pr-hm{order:4} :is(body.pr-focus,body.pr-full) .pr-close{order:5}
    :is(body.pr-focus,body.pr-full) #pr-rail:not(.pr-empty) .pr-sub,:is(body.pr-focus,body.pr-full) [data-sigs]{display:none}
    :is(body.pr-focus,body.pr-full) .pr-verbs{display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:8px;padding:0 8px}
    :is(body.pr-focus,body.pr-full) .pr-verbs.n3{grid-template-columns:repeat(3,minmax(0,1fr))}
    :is(body.pr-focus,body.pr-full) .pr-verb{flex-direction:row;align-items:center;gap:8px;padding:6px 12px 6px 6px;border-radius:12px}
    :is(body.pr-focus,body.pr-full) .pr-verb .pr-g{width:24px;height:24px;border-radius:7px} :is(body.pr-focus,body.pr-full) .pr-verb small,:is(body.pr-focus,body.pr-full) .pr-verb .n{display:none} :is(body.pr-focus,body.pr-full) .pr-verb b{font-weight:500;font-size:12px}
    :is(body.pr-focus,body.pr-full) .pr-minis{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:8px;padding:0 8px;max-width:420px}
    body.pr-full #pr-rail.pr-empty .pr-minis{margin:0 auto} :is(body.pr-focus,body.pr-full) .pr-mini{padding:6px 12px 6px 6px;border-radius:12px} :is(body.pr-focus,body.pr-full) .pr-mini b{margin-left:4px}
    :is(body.pr-focus,body.pr-full) .pr-pin{margin:0 8px}
    body.pr-focus #pulse-panel{max-width:760px;width:100%;margin:0 auto!important;padding:0 20px!important;box-sizing:border-box}
    body.pr-focus #pulse-panel .pulse-msg{font-size:14px!important;line-height:1.6!important;max-width:80%!important}
    body.pr-focus #pulse-bar{max-width:760px;width:100%!important;margin:0 auto!important;box-sizing:border-box;padding:12px 20px 18px!important}
    body.pr-focus #pulse-bar #pulse-input-display{height:48px;font-size:14px!important;border-radius:14px!important}
    body.pr-focus #pulse-bar #pulse-open-btn{width:48px!important;height:48px!important;border-radius:14px!important}
    /* collapsed strip */
    #pr-rail.collapsed{width:${WC}px} #pr-rail.collapsed .pr-scroll,#pr-rail.collapsed #pulse-bar,#pr-rail.collapsed #pulse-panel{display:none!important}
    .pr-strip{display:none;flex-direction:column;align-items:center;padding:10px 0;gap:14px;height:100%}
    #pr-rail.collapsed .pr-strip{display:flex}
    .pr-strip .pr-orb{width:34px;height:34px} .pr-strip .pr-orb .c{inset:8px}
    .pr-strip .vt{writing-mode:vertical-rl;transform:rotate(180deg);font-size:10px;color:${MID};letter-spacing:.04em}
    .pr-strip .dot{width:8px;height:8px;border-radius:50%;background:#D1D1D6} .pr-strip .dot.on{background:${OK};box-shadow:0 0 0 4px rgba(31,122,77,.15)}
    .pr-strip .badge{min-width:20px;height:20px;border-radius:10px;background:${BRAND};color:#fff;font-size:11px;font-weight:600;display:inline-flex;align-items:center;justify-content:center;padding:0 6px}
    .pr-strip .exp{width:30px;height:30px;border-radius:8px;border:.5px solid rgba(0,0,0,.1);background:#fff;display:inline-flex;align-items:center;justify-content:center;padding:0;cursor:pointer}
    /* full-screen overlays that should leave the rail visible (Quote Review) */
    body.pr-on .aqi-ov{right:var(--pr-w)!important;width:auto!important;}
    /* compact header */
    body.pr-hdr .pn-brand > span[style*="border-left"]{display:none!important}
    body.pr-hdr .pn-user-meta,body.pr-hdr .pn-signout{display:none!important}
    body.pr-hdr .pn-user-info{cursor:pointer;position:relative;display:flex;align-items:center;gap:6px}
    body.pr-hdr .pn-user-info::after{content:'▾';font-size:10px;color:${LIGHT}}
    #pr-user-menu{position:absolute;right:0;top:calc(100% + 8px);background:#fff;border:.5px solid rgba(0,0,0,.1);border-radius:12px;box-shadow:0 10px 30px rgba(0,0,0,.12);padding:10px 12px;display:none;flex-direction:column;gap:8px;min-width:200px;z-index:60;text-align:left}
    #pr-user-menu.open{display:flex} #pr-user-menu .pn-user-meta,#pr-user-menu .pn-signout{display:flex!important} #pr-user-menu .pn-user-meta{justify-content:flex-start;font-size:11px;color:${MID}}
    body.pr-hdr .pn-nav-item{font-size:12.5px}
  `;
  const st = document.createElement('style'); st.textContent = css; document.head.appendChild(st);

  const ICO = {
    warning: '<path d="M12 3l10 18H2zM12 10v5M12 18h.01"/>', check: '<path d="M4 12l5 5L20 6"/>', clock: '<circle cx="12" cy="12" r="9"/><path d="M12 7v5l3 2"/>',
    truck: '<path d="M3 17h18l-2 4H5zM5 14l2-8h10l2 8M12 6V3"/>', box: '<path d="M3 7l9-4 9 4v10l-9 4-9-4zM3 7l9 4 9-4M12 11v10"/>', hold: '<circle cx="12" cy="12" r="9"/><path d="M5 5l14 14"/>',
    mail: '<path d="M4 6h16v12H4zM4 7l8 6 8-6"/>', search: '<circle cx="11" cy="11" r="7"/><path d="M20 20l-4-4"/>', globe: '<path d="M3 12h18M12 3a14 14 0 010 18M12 3a14 14 0 000 18"/>',
    chart: '<path d="M4 19V5M4 19h16M8 15l4-6 4 3 4-7"/>', plus: '<path d="M12 4v16M4 12h16"/>', note: '<path d="M5 4h11l3 3v13H5zM8 12h8M8 16h5"/>', move: '<path d="M4 12h12M12 6l6 6-6 6"/>', list: '<path d="M8 6h12M8 12h12M8 18h12M4 6h.01M4 12h.01M4 18h.01"/>',
  };
  const ico = (k, size = 15) => `<svg width="${size}" height="${size}" viewBox="0 0 24 24" fill="none" stroke="#fff" stroke-width="2.2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">${ICO[k] || ICO.clock}</svg>`;
  const tone = (k) => ({ warning: 'amber', check: 'mint', clock: 'ink', truck: 'sea', box: 'ink', hold: 'red', mail: 'amber', search: 'ink', globe: 'sea', chart: 'amber', plus: 'rose', note: 'ink', move: 'sea', list: 'ink' })[k] || 'ink';
  const esc = (s) => String(s == null ? '' : s).replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
  // The serif headline gets one italic flourish: the first number, or the last word.
  const flourish = (t) => { const s = esc(t); const m = s.match(/\d[\d,.%]*\s?[A-Za-z%]*/); if (m) return s.slice(0, m.index) + '<em>' + m[0] + '</em>' + s.slice(m.index + m[0].length); return s.replace(/(\S+)([.!?]?)$/, '<em>$1</em>$2'); };

  const R = window._pulseRail = { state: { on: false, collapsed: false, size: 'rail', page: 'weekhub', pin: null, insights: [], ui: null, overlay: false }, el: null };
  try { R.state.collapsed = localStorage.getItem('pulse_rail_collapsed') === '1'; const sz = localStorage.getItem('pulse_rail_size'); if (sz === 'wide') R.state.size = 'wide'; } catch (_) {}   // focus is never restored: it is a moment, not a setting

  // ── where are we ──
  function pageKey() {
    // Quote Review is a full-page overlay over whatever was open; its Bookings tab is the pricing desk.
    const ov = document.querySelector('.aqi-ov'); if (ov) { const t = ov.querySelector('[data-qtab].on'); return t && t.getAttribute('data-qtab') === 'bookings' ? 'pricing' : 'quotes'; }
    const a = document.querySelector('.pn-nav-item.active'); const id = a ? a.id : ''; const h = (location.hash || '').split('/')[0];
    const grouped = !!document.getElementById('nav-ops') && document.getElementById('nav-ops').style.display !== 'none';   // Operations groups Transit + Pickups for bookings clients
    if (id === 'nav-ops' || (grouped && h === '#map')) return 'ops'; if (h === '#pickups' || (grouped && h === '#receiving')) return 'pickups';
    if (id === 'nav-insights' || (grouped && h === '#performance')) return 'insights'; if (h === '#reports' || id === 'nav-reports') return 'reports';
    if (id === 'nav-receiving' || h === '#receiving') return 'receiving'; if (id === 'nav-map' || h === '#map') return 'transit'; if (h === '#performance') return 'performance'; if (/^#simulator/.test(location.hash)) return 'simulator'; if (h === '#products') return 'products'; if (h === '#home' || id === 'nav-home') return 'home'; if (/^#bookings/.test(location.hash) || id === 'nav-bookings') return 'bookings';
    if (id === 'nav-weekhub' || !id) return 'weekhub'; return 'other';
  }
  const PAGE_LABEL = { weekhub: 'Week Hub', receiving: 'Receiving', transit: 'Transit', performance: 'Supplier performance', simulator: 'Simulator', products: 'Products', home: 'Dashboard', bookings: 'Bookings', ops: 'Operations', pickups: 'Pickups', pricing: 'Pricing desk', insights: 'Reports & Insights', reports: 'Reports', quotes: 'Quote Review', other: 'Pinpoint' };
  const firstName = () => { try { const u = window.Clerk && window.Clerk.user; const n = u && (u.firstName || (u.fullName || '').split(' ')[0]); return n ? String(n).trim() : ''; } catch (_) { return ''; } };
  const greeting = () => { const h = new Date().getHours(); return h < 12 ? 'Good morning' : h < 17 ? 'Good afternoon' : 'Good evening'; };
  const weekLabel = () => { const ws = window.state && window.state.weekStart; if (!ws) return ''; const d = new Date(ws + 'T00:00:00Z'); if (isNaN(d)) return ''; const x = new Date(d); x.setUTCDate(x.getUTCDate() - ((x.getUTCDay() + 6) % 7) + 3); const f = new Date(Date.UTC(x.getUTCFullYear(), 0, 4)); return 'W' + (1 + Math.round(((x - f) / 86400000 - 3 + ((f.getUTCDay() + 6) % 7)) / 7)); };

  // ── ask Pulse (same path as typing) ──
  function fire(q) {
    const input = document.getElementById('pulse-input-display'); if (!input) return;
    if (typeof window.pulseIsOn === 'function' && !window.pulseIsOn()) { const sw = document.getElementById('ptg-sw'); if (sw) sw.click(); }
    input.value = q;
    if (typeof window.pulseSend === 'function') window.pulseSend();
  }
  function prefill(q) { const input = document.getElementById('pulse-input-display'); if (!input) return; input.value = q; input.focus(); try { input.setSelectionRange(q.length, q.length); } catch (_) {} }

  // ── briefing ──
  function brief() {
    const ins = R.state.insights || [], page = R.state.page, pin = R.state.pin, wk = weekLabel();
    const pick = (f) => ins.find(f);
    let head = '', sub = '', sigs = [], eyebrow = 'Pulse · ' + PAGE_LABEL[page] + (wk ? ' · ' + wk : '');
    if (R.state.greet && !pin) {
      const nm = firstName(); head = greeting() + (nm ? ', ' + nm : '') + '.'; sub = 'Pick a briefing, or ask about what is on this page.'; eyebrow = 'Pulse · today' + (wk ? ' · ' + wk : '');
    } else if (pin && pin.page === 'receiving') {
      head = pin.ids.length + (pin.ids.length === 1 ? ' PO pinned.' : ' POs pinned.'); sub = (pin.supplier ? pin.supplier + ' · ' : '') + 'Ask about them, chase, or move them.'; eyebrow = 'Pulse · Receiving · ' + (pin.supplier || wk);
    } else if (pin && pin.page === 'transit') {
      head = pin.label + '.'; sub = 'Ask why, confirm a milestone, or note something on it.'; eyebrow = 'Pulse · Transit · ' + (pin.week || wk);
    } else if (pin && pin.page === 'performance') {
      head = pin.label + '.'; sub = 'Measured history — ask how reliable, how late, or what to expect.'; eyebrow = 'Pulse · Performance';
    } else if (pin && pin.page === 'simulator') {
      head = pin.label + '.'; sub = 'Ask where it stands, compare the options, or pick one.'; eyebrow = 'Pulse · Simulator';
    } else if (pin && pin.page === 'products') {
      head = pin.label + '.'; sub = 'Ask when it lands, why it is late, or what to tell the client.'; eyebrow = 'Pulse · Products';
    } else if (pin && pin.page === 'ops') {
      head = pin.label + '.'; sub = 'Ask where it is, confirm a stage, or what is still open on it.'; eyebrow = 'Pulse · Operations';
    } else if (page === 'ops') {
      head = 'Every confirmed booking, stage by stage.'; sub = 'Ask what is late, what is still open, or where a container is. Open a booking to pin it.';
    } else if (page === 'pickups') {
      head = 'Collected on the day, or not.'; sub = 'Ask which pickups are overdue, due this week, or how a supplier collects.';
    } else if (page === 'pricing') {
      head = 'Cost in, price out.'; sub = 'Ask what is waiting for a price, what margin a booking carries, or what to tell the client.';
    } else if (page === 'quotes') {
      head = 'Quotes under review.'; sub = 'Ask which quotes are waiting, on whom, and what was quoted before.';
    } else if (page === 'insights') {
      head = 'What was measured, not promised.'; sub = 'Ask how suppliers collect, how lanes deliver against the promise, and why bookings missed.';
    } else if (page === 'reports') {
      head = 'Reports & downloads.'; sub = 'Ask what each report holds, or ask me the question instead of downloading.';
    } else if (page === 'home') {
      head = 'What is moving, and what needs you.'; sub = 'Every booking from the ask to the door. Ask what needs a decision, what lands this week, or why something is late.';
    } else if (page === 'bookings') {
      head = 'Ask once, we move it.'; sub = 'Ask where a booking stands, what the price covers, or tell me what to book and I will set it up.';
    } else if (page === 'products') {
      head = 'Planned against promised.'; sub = 'Every SKU judged on the FC date first promised for its movement. Click a brand or a line to pin it.';
    } else if (page === 'simulator') {
      head = 'Options, priced and timed.'; sub = 'Ask VelOzity for a week or a month, or build options from history. I can raise the request for you.';
    } else if (page === 'performance') {
      head = 'Measured, not estimated.'; sub = 'Suppliers and lanes over the last 26 weeks. Click a supplier to pin it.';
    } else if (page === 'receiving') {
      const plan = Array.isArray(window.state && window.state.plan) ? window.state.plan : [], rec = Array.isArray(window.state && window.state.receiving) ? window.state.receiving : [];
      const pos = new Set(plan.map(p => String(p.po_number || '').trim()).filter(Boolean)), got = new Set(rec.map(r => String(r.po_number || '').trim()).filter(Boolean));
      if (pos.size) { const inn = [...pos].filter(p => got.has(p)).length; head = pos.size + ' POs. ' + (inn ? inn + ' in.' : 'None in yet.'); sub = inn >= pos.size ? 'Everything planned has landed.' : (pos.size - inn) + ' still to come. Tick POs to pin them.'; }
      else { head = 'Receiving.'; sub = 'Tick POs in the table to pin them here.'; }
      const r = pick(i => /receiv|PO/i.test(i.text)); if (r) sigs.push(r);
    } else if (page === 'transit') {
      const t = pick(i => i.icon === 'truck' || i.icon === 'hold' || /transit|lane|container|customs/i.test(i.text));
      head = t ? t.text : 'Transit movements.'; sub = 'Open a movement to pin it here.';
      sigs = ins.filter(i => i !== t && /transit|lane|container|customs|depart|arriv/i.test(i.text)).slice(0, 2);
      if (t) R._headQ = t.pulse_question;
    } else {
      head = ins[0] ? ins[0].text : (wk ? 'Week ' + wk.slice(1) + '.' : 'Pulse.'); sub = ins[1] ? ins[1].text : (ins.length ? '' : 'Loading the week…');
      sigs = ins.slice(2, 5);
      R._headQ = ins[0] && ins[0].pulse_question; R._subQ = ins[1] && ins[1].pulse_question;
    }
    return { eyebrow, head, sub, sigs };
  }
  function verbs() {
    const page = R.state.page, pin = R.state.pin, wk = weekLabel(), wkN = Number((wk || 'W0').slice(1)) || 0;
    const V = (icon, b, small, run, n) => ({ icon, b, small, run, n });
    if (pin && pin.page === 'receiving') {
      const ids = pin.ids.join(', '), who = pin.supplier ? pin.supplier : 'the supplier';
      return [V('check', 'Which are in?', `of the ${pin.ids.length} pinned`, () => fire(`Which of these POs have been received, and which are still outstanding: ${ids}?`), pin.ids.length),
        V('mail', `Chase ${who}`, 'email, held 60 s', () => fire(`Email ${who} to chase these POs${pin.supplier ? '' : ''}: ${ids}. Ask for the delivery date and keep it short.`)),
        V('move', 'Move to next week', `W${wkN + 1}`, () => fire(`Move these POs to next week: ${ids}.`)),
        V('chart', `${pin.supplier || 'Supplier'} history`, 'last 8 weeks', () => fire(`How has ${who} performed on receiving over the last 8 weeks — on time, late, how late?`))];
    }
    if (pin && pin.page === 'transit') {
      return [V('search', 'Where is it?', 'and why, if late', () => fire(`Where is ${pin.label} right now, and if it is late, why?`)),
        V('truck', 'Confirm departure', 'if tracking has seen it', () => fire(`Confirm departure for ${pin.label}.`)),
        V('note', 'Add a note', 'on the movement', () => prefill(`Note on ${pin.label}: `)),
        V('mail', 'Tell the client', 'draft a delay note', () => fire(`Draft an email to the client about the status of ${pin.label} — what happened, the new ETA, and what we are doing.`))];
    }
    if (page === 'receiving') {
      return [V('warning', "Who's behind", 'receiving, and why', () => fire('Which suppliers are behind on receiving this week, and by how much?')),
        V('list', 'Not received yet', 'this week', () => fire('Which POs have not been received yet this week?')),
        V('mail', 'Chase a supplier', 'type the name', () => prefill('Email ')),
        V('chart', 'Receiving summary', 'two lines', () => fire('Summarise receiving for this week in two lines.'))];
    }
    if (pin && pin.page === 'performance') {
      const who = pin.supplier || pin.label;
      return [V('chart', `How reliable is ${who}?`, 'fill, on time, trend', () => fire(`How reliable is ${who} — fill rate, on time, how late, and is it getting better or worse?`)),
        V('clock', 'What to expect', 'next week from them', () => fire(`Based on measured history, what should we expect from ${who} next week — volume against plan and lateness?`)),
        V('warning', 'Where it slips', 'packing list or receipt', () => fire(`Where does ${who} slip — the packing list date, the receipt date, or short deliveries? Use measured figures with sample sizes.`)),
        V('mail', 'Note for the client', 'two lines', () => fire(`Write two lines for the client on ${who}'s measured performance — fill rate and lateness, with the sample.`))];
    }
    if (pin && pin.page === 'simulator') {
      const ref = pin.ref || pin.label;
      return [V('list', 'Where it stands', 'state and options', () => fire(`Where does ${ref} stand — state, options and prices, and what happens next?`)),
        V('chart', 'Compare options', 'price, days, cutoff', () => fire(`Compare the options on ${ref} on price and days against the need-by date, using measured lane history for the days. Which would you pick and why?`)),
        V('clock', 'Will it make the date?', 'measured transit', () => fire(`For each option on ${ref}, will it be in the Sydney FC by the need-by date on measured transit (P50 and P90), not the quoted days?`)),
        V('mail', 'Note for the team', 'two lines', () => fire(`Write two lines on ${ref} for the team: what was asked, what's on the table, what's next.`))];
    }
    if (pin && pin.page === 'products') {
      const what = pin.label;
      return [V('clock', 'When does it land?', 'planned vs current', () => fire(`When does ${what} land at the FC — the date first planned and the current date — and is it late?`)),
        V('warning', 'Why late?', 'which movement', () => fire(`Is ${what} delayed, and if so which movement is carrying it and where is that movement now?`)),
        V('list', 'What else is on it', 'same movement', () => fire(`What other products are on the same movement as ${what}?`)),
        V('mail', 'Tell the client', 'two lines', () => fire(`Write two lines for the client on ${what}: planned FC date, current FC date, and what we are doing about it.`))];
    }
    if (pin && pin.page === 'ops') {
      const ref = pin.label;
      return [V('search', 'Where is it?', 'stage and reference', () => fire(`Where is ${ref} right now — which stage, which container or AWB, and is it on time for the need-by date?`)),
        V('list', 'What is open', 'on this booking', () => fire(`What is still open on ${ref} — collection, container, MBL, or a stage to confirm — and who moves it?`)),
        V('note', 'Add a note', 'on the booking', () => prefill(`Note on ${ref}: `)),
        V('mail', 'Tell the client', 'two lines', () => fire(`Write two lines for the client on ${ref}: where it is, when it lands, and anything they need to do.`))];
    }
    if (page === 'ops') {
      return [V('hold', "What's late", 'and how late', () => fire('Which confirmed bookings are late or at risk on the Operations board, and by how many days?')),
        V('list', 'Still open', 'container, MBL, stages', () => fire('What is still open on the Operations board — containers to advise, MBLs to add, collections to record, stages to confirm?')),
        V('clock', 'Landing this week', 'by booking', () => fire('Which bookings land this week, and are any behind their need-by date?')),
        V('chart', 'Board in 2 lines', 'for the stand-up', () => fire('Summarise the Operations board in two lines for the stand-up.'))];
    }
    if (page === 'pickups') {
      return [V('warning', 'Overdue', 'nothing recorded', () => fire('Which pickups are overdue — the goods-ready day has passed and no collection is recorded — and who do we chase?')),
        V('clock', 'Due this week', 'by supplier', () => fire('Which pickups are due this week, by supplier and day?')),
        V('chart', 'Who collects late', 'last 30 days', () => fire('Which suppliers were collected late in the last 30 days, and by how many days on average?')),
        V('mail', 'Chase a supplier', 'type the name', () => prefill('Email '))];
    }
    if (page === 'pricing') {
      return [V('list', 'To price', 'waiting on us', () => fire('Which bookings are waiting for a price, how long have they waited, and is the partner cost in?')),
        V('chart', 'Thinnest margin', 'priced, not released', () => fire('Which priced bookings carry the thinnest margin, and which are under the floor?')),
        V('clock', 'With the client', 'released, not accepted', () => fire('Which prices are with the client and not yet accepted, and for how long?')),
        V('mail', 'Nudge the client', 'two lines', () => prefill('Write two lines nudging the client to accept the price on '))];
    }
    if (page === 'quotes') {
      return [V('list', 'Waiting', 'on whom', () => fire('Which air and sea quotes are waiting, and on whom?')),
        V('chart', 'Quoted before', 'same vendor', () => prefill('What did we quote before for ')),
        V('clock', 'Expiring', 'this week', () => fire('Which quotes expire this week?'))];
    }
    if (page === 'insights') {
      return [V('chart', 'OTIF trend', 'last 6 months', () => fire('How has on time in full moved over the last six months, and what drove the misses?')),
        V('truck', 'Lanes vs promise', 'door to door', () => fire('Which lanes deliver against the promised days, and which run over, by how much?')),
        V('warning', 'Supplier grades', 'who slips', () => fire('Grade the suppliers on collecting on the day — who slips, by how much, and is it improving?')),
        V('list', 'The misses', 'why each', () => fire('List the bookings that missed their need-by date and why — supplier, carrier, clearance, delivery or plan.'))];
    }
    if (page === 'reports') {
      return [V('list', 'What is in each', 'report', () => fire('What does each report on this page contain, and which should I use for what?')),
        V('chart', 'Ask instead', 'no download', () => prefill('Instead of the report, tell me ')),
        V('clock', 'This week', 'in two lines', () => fire('Give me this week in two lines.'))];
    }
    if (page === 'home') {
      return [V('warning', 'What needs me?', 'decisions & exceptions', () => fire('What on my dashboard needs a decision from me or is off plan, and what is the next step on each?')),
        V('clock', 'Landing this week', 'by product', () => fire('Which bookings and products land this week, and are any behind the need-by date?')),
        V('list', 'Where is everything', 'one line each', () => fire('Give me one line per live booking: where it is now, when it lands, and whether it is on time.')),
        ...(window.pinpointPartnerOps ? [] : [V('truck', 'Book something', 'tell me what', () => fire('I want to make a booking — ask me for the pickup, the goods, when they are ready and when I need them, then set it up for me to review.'))])];
    }
    if (page === 'bookings') {
      return [V('list', 'Where do they stand', 'live bookings', () => fire('Where does each live booking stand — requested, priced, released, confirmed — and what is waiting on whom?')),
        V('clock', 'Will it make the date?', 'lane vs need-by', () => fire('For each booking with a need-by date, does the lane make it, and if not what would?')),
        V('mail', 'Note for the team', 'two lines', () => fire('Write two lines for VelOzity on the bookings that need action today.'))];
    }
    if (page === 'products') {
      return [V('warning', "What's delayed", 'worst first', () => fire('Which products are delayed against their planned FC receipt date, worst first, with units?')),
        V('chart', 'By brand', 'on time share', () => fire('How is each brand tracking — units on time, delayed and delivered late?')),
        V('clock', 'Landing this week', 'at the FC', () => fire('Which products land at the FC this week, and are any of them late?')),
        V('list', 'Not booked yet', 'no movement', () => fire('Which planned products have no movement booked yet?'))];
    }
    if (page === 'simulator') {
      return [V('list', 'Open requests', 'where each stands', () => fire('What door-to-door requests are open and where does each stand? What needs my action?')),
        V('truck', 'Ask for options', 'next plan week', () => fire('Ask VelOzity for door-to-door options for the next plan week — tell me the week and the volume first, and propose the request.')),
        V('chart', 'From history', 'instant options', () => fire('Build door-to-door options from history for the next plan week and tell me what came back.')),
        V('clock', 'Need-by check', 'against measured transit', () => fire('For the open requests, which options make the need-by date on measured transit, P50 and P90?'))];
    }
    if (page === 'performance') {
      return [V('chart', 'Least reliable', 'suppliers, measured', () => fire('Which suppliers are least reliable on measured history — fill rate and lateness — and by how much?')),
        V('truck', 'Sea vs quoted', 'achieved transit', () => fire('How long does sea really take against what was quoted, door to door, and which stage slips most?')),
        V('clock', 'Air vs quoted', 'achieved transit', () => fire('How long does air really take against what was quoted, and how reliable is landed to FC?')),
        V('list', 'Next week outlook', 'volume and lateness', () => fire('Based on measured supplier and lane history, what should we expect next week on volume, lateness and transit?'))];
    }
    if (page === 'transit') {
      return [V('hold', "What's late", 'and how late', () => fire('Which movements are late or at risk, and by how much?')),
        V('truck', 'Departures to confirm', 'tracking has seen them', () => fire('Which departures has tracking seen that we have not confirmed yet?')),
        V('warning', 'Customs holds', 'open right now', () => fire('Which movements are on customs hold right now, and for how long?')),
        V('chart', 'Transit in 2 lines', 'for the client', () => fire('Summarise transit for the client in two lines.'))];
    }
    return [V('warning', "What's at risk", 'this week', () => fire("What's at risk this week?")),
      V('search', "Who's behind", 'receiving, and why', () => fire('Which suppliers are behind on receiving this week, and why?')),
      V('globe', 'Where is…', 'a container or PO', () => prefill('Where is ')),
      V('chart', 'Week in 2 lines', 'for the stand-up', () => fire('Give me this week in two lines for the stand-up.'))];
  }

  // ── build ──
  function build() {
    if (R.el) return R.el;
    const rail = document.createElement('aside'); rail.id = 'pr-rail'; rail.className = 'hidden'; rail.setAttribute('aria-label', 'Pulse');
    rail.innerHTML = `
      <div class="pr-handle" role="separator" aria-orientation="vertical" aria-label="Resize Pulse — drag, or double-click for Focus" title="Drag to resize · double-click for Focus"><i></i><i></i><i></i></div>
      <div class="pr-strip">
        <div class="pr-orb" role="button" aria-label="Open Pulse" title="Open Pulse"><span class="r"></span><span class="r two"></span><span class="c"></span></div>
        <span class="dot" data-voice></span><span class="vt" data-voice-txt>Pulse</span>
        <div style="flex:1"></div>
        <div style="display:flex;flex-direction:column;align-items:center;gap:4px"><span class="badge" data-tasks>0</span><span class="vt" style="font-size:9.5px">Tasks</span></div>
        <button class="exp" aria-label="Expand Pulse" title="Expand"><svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="${MID}" stroke-width="2" aria-hidden="true"><path d="M15 6l-6 6 6 6"/></svg></button>
      </div>
      <div class="pr-scroll">
        <div class="pr-surface">
          <div class="pr-row">
            <div class="pr-orb" title="Pulse"><span class="r"></span><span class="r two"></span><span class="c"></span></div>
            <div class="pr-eyebrow" data-eyebrow>Pulse</div>
            <div class="pr-snap" data-snap><span data-size="rail">Rail</span><span data-size="wide">Wide</span><span data-size="focus">Focus</span></div>
            <label class="pr-spk" data-spk title="Spoken answers"><span class="sw"></span>Spoken</label>
            <span class="pr-hm">
              <button class="pr-mini" data-mini="tasks" title="Pulse tasks" aria-label="Pulse tasks"><span class="pr-g rose">${ico('check', 13)}</span><span>Tasks</span><b data-tasks>0</b></button>
              <button class="pr-mini" data-mini="meetings" title="Pulse meetings" aria-label="Pulse meetings"><span class="pr-g ink">${ico('clock', 13)}</span><span>Meetings</span><b data-meetings>—</b></button>
            </span>
            <button class="pr-close" data-close aria-label="Back to the rail" title="Back to the rail (Esc)">✕</button>
            <button class="pr-fold" aria-label="Collapse Pulse" title="Collapse"><svg width="13" height="13" viewBox="0 0 24 24" fill="none" stroke="${MID}" stroke-width="2.2" aria-hidden="true"><path d="M9 6l6 6-6 6"/></svg></button>
          </div>
          <div class="pr-head" data-head></div>
          <div class="pr-sub" data-sub></div>
          <div class="pr-pills" data-pills role="group" aria-label="Briefings"></div>
          <div class="pr-brief" data-brief style="display:none"></div>
          <div data-sigs></div>
        </div>
        <div class="pr-pin" data-pin style="display:none"></div>
        <div class="pr-verbs" data-verbs></div>
        <div class="pr-spend" data-spend></div>
      </div>`;
    document.body.appendChild(rail);
    R.el = rail;
    rail.querySelector('.pr-fold').onclick = () => setCollapsed(true);
    rail.querySelector('[data-close]').onclick = () => setSize(R.state.size === 'full' ? 'half' : 'rail');
    rail.querySelectorAll('[data-snap] span').forEach(sp => { sp.onclick = () => setSize(sp.dataset.size); });
    const dim = document.createElement('div'); dim.id = 'pr-dim'; dim.onclick = () => setSize('rail'); document.body.appendChild(dim);
    // The handle: drag to any width, snap on release to the nearest of rail / wide / focus (or fold if dragged shut).
    const h = rail.querySelector('.pr-handle'); let drag = null;
    h.addEventListener('pointerdown', (e) => { if (e.button !== 0) return; drag = { x0: e.clientX, w0: rail.getBoundingClientRect().width, moved: false }; h.setPointerCapture(e.pointerId); rail.classList.add('dragging'); document.body.classList.add('pr-dragging'); e.preventDefault(); });
    h.addEventListener('pointermove', (e) => { if (!drag) return; const w = Math.max(WC, Math.min(focusW(), drag.w0 + (drag.x0 - e.clientX))); if (Math.abs(e.clientX - drag.x0) > 3) drag.moved = true; if (drag.moved) document.documentElement.style.setProperty('--pr-w', w + 'px'); });
    const endDrag = (e) => { if (!drag) return; const d = drag; drag = null; rail.classList.remove('dragging'); document.body.classList.remove('pr-dragging'); try { h.releasePointerCapture(e.pointerId); } catch (_) {} if (!d.moved) return; const w = rail.getBoundingClientRect().width; if (w < 220) { setCollapsed(true); return; } const cands = [['rail', W], ['wide', WW], ['half', halfW()], ['focus', focusW()]]; cands.sort((a, b) => Math.abs(a[1] - w) - Math.abs(b[1] - w)); if (R.state.collapsed) { R.state.collapsed = false; rail.classList.remove('collapsed'); try { localStorage.setItem('pulse_rail_collapsed', '0'); } catch (_) {} } setSize(cands[0][0]); };
    h.addEventListener('pointerup', endDrag); h.addEventListener('pointercancel', endDrag);
    h.addEventListener('dblclick', () => setSize(R.state.size === 'focus' ? 'rail' : 'focus'));
    document.addEventListener('keydown', (e) => {
      if ((e.metaKey || e.ctrlKey) && e.shiftKey && (e.key === 'P' || e.key === 'p')) { e.preventDefault(); if (R.state.collapsed) setCollapsed(false); setSize(R.state.size === 'focus' ? 'rail' : 'focus'); }
      else if (e.key === 'Escape' && R.state.size === 'focus') setSize('rail');
    });
    rail.querySelector('.pr-strip .exp').onclick = () => setCollapsed(false);
    rail.querySelector('.pr-strip .pr-orb').onclick = () => setCollapsed(false);
    rail.querySelector('[data-spk]').onclick = (e) => { e.preventDefault(); const s = document.getElementById('pa-spoken'); if (s) s.click(); };
    rail.querySelector('[data-head]').onclick = () => { if (R._headQ) fire(R._headQ); };
    rail.querySelector('[data-sub]').onclick = () => { if (R._subQ) fire(R._subQ); };
    rail.querySelectorAll('[data-mini]').forEach(m => { m.onclick = () => { const strip = document.getElementById(m.dataset.mini === 'tasks' ? 'pt-strip' : 'pm-strip'); if (!strip) return; const head = strip.querySelector('.pt-head, .pm-head'); if (head && !strip.classList.contains('open')) head.click(); strip.scrollIntoView({ behavior: 'smooth', block: 'nearest' }); }; });
    return rail;
  }
  // Move the existing panel and bar into the rail (and back).
  function adopt() {
    const panel = document.getElementById('pulse-panel'), bar = document.getElementById('pulse-bar'), rail = R.el;
    if (!panel || !bar || !rail) return false;
    const scroll = rail.querySelector('.pr-scroll');
    if (panel.parentNode !== scroll) scroll.appendChild(panel);
    if (bar.parentNode !== rail) rail.appendChild(bar);
    // The rail scrolls as one column, so a new message must bring the column down with it.
    const chat = document.getElementById('pulse-chat');
    if (chat && !chat._prObs) { chat._prObs = new MutationObserver(() => { requestAnimationFrame(() => { scroll.scrollTop = scroll.scrollHeight; }); }); chat._prObs.observe(chat, { childList: true, subtree: true }); }
    return true;
  }
  function release() {
    const panel = document.getElementById('pulse-panel'), bar = document.getElementById('pulse-bar');
    if (panel && panel.parentNode !== document.body) document.body.appendChild(panel);
    if (bar && bar.parentNode !== document.body) document.body.appendChild(bar);
  }

  function paint() {
    const rail = R.el; if (!rail) return;
    const b = brief();
    rail.querySelector('[data-eyebrow]').textContent = b.eyebrow;
    rail.querySelector('[data-head]').innerHTML = flourish(b.head);
    rail.querySelector('[data-sub]').textContent = b.sub;
    rail.querySelector('[data-sigs]').innerHTML = b.sigs.map((s, i) => `<div class="pr-sig"${i === b.sigs.length - 1 ? ' style="padding-bottom:0"' : ''}><span class="pr-g ${tone(s.icon)}">${ico(s.icon, 14)}</span><span class="t" title="${esc(s.text)}">${esc(s.text)}</span><button data-q="${esc(s.pulse_question || s.text)}">Ask</button></div>`).join('');
    rail.querySelectorAll('[data-sigs] button').forEach(bt => { bt.onclick = () => fire(bt.dataset.q); });
    const pin = R.state.pin, pinEl = rail.querySelector('[data-pin]');
    if (pin) { pinEl.style.display = ''; pinEl.innerHTML = `<span class="pr-g rose" style="width:22px;height:22px;border-radius:7px"></span><span>About <b>${esc(pin.page === 'receiving' ? (pin.ids.length + (pin.ids.length === 1 ? ' PO' : ' POs')) : pin.label)}</b>${pin.supplier ? ' · ' + esc(pin.supplier) : (pin.week ? ' · ' + esc(pin.week) : '')}</span> <a data-unpin>unpin</a>`; pinEl.querySelector('[data-unpin]').onclick = () => setPin(null, true); }
    else pinEl.style.display = 'none';
    paintPills();
    const vs = verbs(); const vEl = rail.querySelector('[data-verbs]'); vEl.classList.toggle('n3', vs.length === 3);
    vEl.innerHTML = vs.map((v, i) => `<button class="pr-verb" data-v="${i}"><span class="pr-g ${tone(v.icon)}">${ico(v.icon)}</span><b>${esc(v.b)}</b><small>${esc(v.small)}</small>${v.n ? `<span class="n">${v.n}</span>` : ''}</button>`).join('');
    vEl.querySelectorAll('.pr-verb').forEach(bt => { bt.onclick = () => vs[Number(bt.dataset.v)].run(); });
    // mirrors
    const spk = document.getElementById('pa-spoken'); rail.querySelector('[data-spk]').classList.toggle('on', !!(spk && spk.classList.contains('on')));
    const tn = (document.querySelector('#pt-strip .pt-n') || {}).textContent || ''; const tcount = (tn.match(/\d+/) || ['0'])[0];
    rail.querySelectorAll('[data-tasks]').forEach(e => { e.textContent = tcount; e.classList.toggle('zero', tcount === '0'); });
    const mn = (document.querySelector('#pm-strip .pm-n') || {}).textContent || ''; rail.querySelectorAll('[data-meetings]').forEach(e => { const n = (mn.trim().match(/^\d+/) || [''])[0]; e.textContent = n || '—'; e.classList.toggle('zero', !n || n === '0'); });   // a number or nothing on the badge; 'not set up' stays in the strip
    rail.querySelector('[data-tasks].badge').style.visibility = tcount === '0' ? 'hidden' : '';
    window._pulsePage = { key: R.state.page, label: PAGE_LABEL[R.state.page] || 'Pinpoint' };
  }

  // ── briefings: CEO · COO · CFO (Warehouse for a partner) ──
  const BRIEF = { kinds: () => (window.pinpointIsPartner === true ? ['warehouse'] : ['ceo', 'coo', 'cfo']), label: { ceo: 'CEO', coo: 'COO', cfo: 'CFO', warehouse: 'Warehouse' }, title: { ceo: 'CEO briefing', coo: 'COO briefing', cfo: 'CFO briefing', warehouse: 'Warehouse briefing' } };
  function paintPills() {
    const el = R.el && R.el.querySelector('[data-pills]'); if (!el) return;
    const kinds = BRIEF.kinds(); const cur = R.state.brief && R.state.brief.kind;
    el.innerHTML = kinds.map(k => `<button type="button" class="pr-pill${cur === k ? ' on' : ''}" data-kind="${k}" aria-pressed="${cur === k ? 'true' : 'false'}"><span class="d"></span>${BRIEF.label[k]}</button>`).join('') + (cur ? '<button type="button" class="x" data-brief-close title="Close the briefing">close</button>' : '');
    el.querySelectorAll('.pr-pill').forEach(b => { b.onclick = () => openBrief(b.dataset.kind, b.dataset.kind === cur); });
    const x = el.querySelector('[data-brief-close]'); if (x) x.onclick = () => closeBrief();
  }
  async function fetchBrief(kind, refresh) {
    const r = await fetch(apiBase() + '/pulse/briefing?kind=' + encodeURIComponent(kind) + (refresh ? '&refresh=1' : ''), { headers: await authHeaders() });
    if (!r.ok) throw new Error('HTTP ' + r.status); return r.json();
  }
  async function openBrief(kind, refresh) {
    const box = R.el && R.el.querySelector('[data-brief]'); if (!box) return;
    R.state.brief = { kind, loading: true }; if (R.state.greet) { R.state.greet = false; paint(); } else paintPills();
    box.style.display = ''; box.innerHTML = `<div class="h"><b>${esc(BRIEF.title[kind])}</b><small>reading…</small></div>`;
    try { const d = await fetchBrief(kind, refresh); if (!R.state.brief || R.state.brief.kind !== kind) return; R.state.brief = { kind, data: d }; renderBrief(d); try { localStorage.setItem('pulse_brief_kind', kind); } catch (_) {} }
    catch (e) { box.innerHTML = `<div class="h"><b>${esc(BRIEF.title[kind])}</b></div><div class="empty">Could not read the briefing just now.</div>`; }
    box.scrollIntoView({ behavior: 'smooth', block: 'nearest' });
  }
  function closeBrief() { R.state.brief = null; const box = R.el && R.el.querySelector('[data-brief]'); if (box) { box.style.display = 'none'; box.innerHTML = ''; } paintPills(); paint(); }
  function renderBrief(d) {
    const box = R.el && R.el.querySelector('[data-brief]'); if (!box) return;
    const when = d.built_at ? new Date(d.built_at) : null; const hhmm = when ? when.toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' }) : '';
    const many = (d.sections || []).length > 1;
    const lines = (sec) => (sec.lines || []).map((l, i) => `<div class="l"><span class="pr-g ${tone(l.icon)}">${ico(l.icon, 12)}</span><span class="t">${esc(l.text)}</span>${l.ask ? `<button data-q="${esc(l.ask)}">Ask</button>` : ''}</div>`).join('');
    box.innerHTML = `<div class="h"><b>${esc(d.title || BRIEF.title[d.kind])}</b><small>${hhmm ? 'as of ' + hhmm + ' · ' : ''}<a data-refresh>refresh</a></small></div>` +
      ((d.sections || []).length ? (d.sections || []).map(sec => (many ? `<div class="c">${esc(sec.name || sec.client)}</div>` : '') + lines(sec)).join('') : '<div class="empty">Nothing to brief yet.</div>');
    box.querySelectorAll('button[data-q]').forEach(b => { b.onclick = () => fire(b.dataset.q); });
    const rf = box.querySelector('[data-refresh]'); if (rf) rf.onclick = () => openBrief(d.kind, true);
  }
  // First visit of the day: the rail opens on the pills with a greeting. Once per browser per day.
  function greetIfNew() {
    const day = new Date().toISOString().slice(0, 10); let seen = null; try { seen = localStorage.getItem('pulse_greet_day'); } catch (_) {}
    if (seen === day) return false;
    try { localStorage.setItem('pulse_greet_day', day); } catch (_) {}
    R.state.greet = true; if (layoutOf() === 'dashboard') applyLayout('half', false); paint();
    return true;
  }

  function setCollapsed(c, persist) {
    R.state.collapsed = !!c; if (persist !== false) { try { localStorage.setItem('pulse_rail_collapsed', c ? '1' : '0'); } catch (_) {} }
    if (R.el) R.el.classList.toggle('collapsed', !!c);
    if (c && R.state.size === 'focus') R.state.size = 'rail';
    layout();
  }
  function setSize(sz, persist) {
    if (!(sz in SIZES)) sz = 'rail';
    R.state.size = sz; if (persist !== false) { try { localStorage.setItem('pulse_rail_size', sz === 'focus' ? 'rail' : sz); } catch (_) {} }
    if (sz === 'full') { const m = document.getElementById('pr-user-menu'); if (m) m.classList.remove('open'); }
    if (R.el) { R.el.querySelectorAll('[data-snap] span').forEach(sp => sp.classList.toggle('on', sp.dataset.size === sz)); R.el.classList.toggle('collapsed', false); }
    if (sz !== 'rail' && R.state.collapsed) { R.state.collapsed = false; if (persist !== false) { try { localStorage.setItem('pulse_rail_collapsed', '0'); } catch (_) {} } }
    layout();
    if (sz === 'focus') { const i = document.getElementById('pulse-input-display'); if (i && !i.disabled) setTimeout(() => i.focus(), 50); }
    window.dispatchEvent(new CustomEvent('pulse:rail-size', { detail: { size: sz } }));
  }
  function layout() {
    const on = R.state.on; document.body.classList.toggle('pr-on', on);
    if (!on) return;
    const hdr = document.querySelector('.pn-nav'); const top = hdr ? Math.round(hdr.getBoundingClientRect().bottom) : 52;
    document.documentElement.style.setProperty('--pr-top', Math.max(0, top) + 'px');
    const overlay = window.innerWidth < OVERLAY_BELOW; R.state.overlay = overlay; document.body.classList.toggle('pr-overlay', overlay);
    // On a narrow screen the open rail floats over the page, so start it folded unless the person has chosen otherwise.
    let chosen = null; try { chosen = localStorage.getItem('pulse_rail_collapsed'); } catch (_) {}
    if (overlay && chosen == null && !R.state.collapsed) { R.state.collapsed = true; R.el && R.el.classList.add('collapsed'); }
    const focus = !R.state.collapsed && R.state.size === 'focus'; document.body.classList.toggle('pr-focus', focus);
    document.body.classList.toggle('pr-full', !R.state.collapsed && R.state.size === 'full'); emptyState();
    const w = R.state.collapsed ? WC : sizeW(R.state.size);
    document.documentElement.style.setProperty('--pr-w', w + 'px');
    if (R.el) R.el.classList.toggle('pr-w2', !R.state.collapsed && w >= 680);
    paintLayoutToggle();
  }

  // ── layout: Dashboard / Half / Conversational ──
  function applyLayout(mode, persist) {
    if (!LAYOUTS.includes(mode)) return;
    if (!R.state.on) { try { enable(); } catch (_) {} }
    // persist === false (the once-a-day greeting) opens the rail for now without writing the person's layout,
    // so the next page load — a client switch reloads — comes back the way they left it, not open again.
    if (mode === 'dashboard') setCollapsed(true, persist);
    else if (mode === 'half') setSize('half', persist);
    else setSize('full', persist);
    R.state.layout = mode;
    if (persist) savePref({ layout: mode });
  }
  function paintLayoutToggle() {
    const box = document.getElementById('pr-layout'); if (!box) return;
    const cur = layoutOf(); box.querySelectorAll('button').forEach(b => b.classList.toggle('on', b.dataset.layout === cur));
  }
  function buildLayoutToggle() {
    if (document.getElementById('pr-layout')) return;
    const brand = document.querySelector('.pn-nav .pn-brand'); if (!brand || !brand.parentElement) return;
    const box = document.createElement('div'); box.id = 'pr-layout'; box.className = 'pr-layout'; box.setAttribute('role', 'group'); box.setAttribute('aria-label', 'Layout');
    const ic = { dashboard: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round"><rect x="3" y="3" width="7" height="7" rx="1.5"/><rect x="14" y="3" width="7" height="7" rx="1.5"/><rect x="3" y="14" width="7" height="7" rx="1.5"/><rect x="14" y="14" width="7" height="7" rx="1.5"/></svg>',
      half: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round"><rect x="3" y="4" width="18" height="16" rx="2"/><path d="M12 4v16"/><path d="M15.5 10h2M15.5 13h2"/></svg>',
      conversational: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round"><path d="M4 5h16v11H9l-5 4z"/><path d="M8 9h8M8 12h5"/></svg>' };
    const title = { dashboard: 'Dashboard — Pulse folded to the edge', half: 'Half — the page and Pulse side by side', conversational: 'Conversational — Pulse is the page' };
    box.innerHTML = LAYOUTS.map(m => `<button type="button" data-layout="${m}" title="${title[m]}" aria-label="${title[m]}">${ic[m]}</button>`).join('');
    box.querySelectorAll('button').forEach(b => b.onclick = () => applyLayout(b.dataset.layout, true));
    // Brand and toggle share one flex cell, so the header's space-between still centres the nav.
    const wrap = document.createElement('div'); wrap.className = 'pr-brandwrap'; wrap.style.cssText = 'display:flex;align-items:center;flex:none';
    brand.parentElement.insertBefore(wrap, brand); wrap.appendChild(brand); wrap.appendChild(box); paintLayoutToggle();
  }
  async function authHeaders() { let token = null; if (window.Clerk?.session) { try { token = await window.Clerk.session.getToken(); } catch (_) {} } const h = { 'Content-Type': 'application/json' }; if (token) h.Authorization = 'Bearer ' + token; if (window.pinpointClient) h['x-pinpoint-client'] = window.pinpointClient; return h; }
  const apiBase = () => (document.querySelector('meta[name="api-base"]')?.content || window.apiBase || '').replace(/\/+$/, '');
  async function loadPrefs() { try { const r = await fetch(apiBase() + '/me/prefs', { headers: await authHeaders() }); return r.ok ? await r.json() : null; } catch (_) { return null; } }
  let _saveT = null;
  function savePref(patch) { clearTimeout(_saveT); _saveT = setTimeout(async () => { try { await fetch(apiBase() + '/me/prefs', { method: 'PUT', headers: await authHeaders(), body: JSON.stringify(patch) }); } catch (_) {} }, 250); }

  // ── pins ──
  function setPin(pin, byUser) {
    R.state.pin = pin; window._pulsePin = pin ? { page: pin.page, label: pin.label, ids: pin.ids || [] } : null;
    if (byUser && pin == null) R._unpinned = true;
    paint();
  }
  function readReceivingPin() {
    if (R.state.page !== 'receiving') return;
    const boxes = [...document.querySelectorAll('.recv-row-check[data-po]:checked')];
    const ids = [...new Set(boxes.map(b => b.dataset.po).filter(Boolean))];
    if (!ids.length) { if (R.state.pin && R.state.pin.page === 'receiving') setPin(null); return; }
    const sel = document.getElementById('recv-supplier'); const supplier = sel && sel.value ? sel.value : '';
    setPin({ page: 'receiving', label: `${ids.length} selected PO${ids.length === 1 ? '' : 's'}${supplier ? ' from ' + supplier : ''}`, ids, supplier });
  }
  document.addEventListener('change', (e) => { const t = e.target; if (t && (t.classList.contains('recv-row-check') || t.id === 'recv-check-all' || t.id === 'recv-supplier')) setTimeout(readReceivingPin, 0); });
  document.addEventListener('click', (e) => {
    const pick = e.target.closest && e.target.closest('[data-act="pick"][data-uid]');
    if (pick && R.state.page === 'transit') {
      const uid = pick.dataset.uid; const monos = pick.querySelectorAll('.tm-mono'); const short = monos.length ? monos[monos.length - 1].textContent.trim() : uid; const wk = pick.querySelector('.tm-wk') ? pick.querySelector('.tm-wk').textContent.trim() : '';
      setPin({ page: 'transit', label: short, ids: [uid], week: wk }); return;
    }
    if (e.target.closest && e.target.closest('[data-act="panel-close"]') && R.state.pin && R.state.pin.page === 'transit') setPin(null);
    // Operations board: opening a booking's card pins it; closing the drawer unpins.
    const oc = e.target.closest && e.target.closest('#page-map .ops-c[data-open]');
    if (oc && R.state.page === 'ops') { const ref = (oc.querySelector('.ref') || {}).textContent || ''; if (ref.trim()) setPin({ page: 'ops', label: ref.trim(), ids: [oc.getAttribute('data-open')] }); return; }
  }, true);

  // ── wiring ──
  function onPage() {
    if (R.state.pin && R.state.pin.page === 'ops' && !document.getElementById('ops-ov')) setPin(null);   // the drawer closed
    const p = pageKey(); if (p === R.state.page) return;
    R.state.page = p; if (R.state.pin && R.state.pin.page !== p) setPin(null); paint();
  }
  function observe() {
    const nav = document.getElementById('pn-nav-items'); if (nav) new MutationObserver(onPage).observe(nav, { attributes: true, subtree: true, attributeFilter: ['class'] });
    window.addEventListener('hashchange', () => setTimeout(onPage, 0)); setInterval(onPage, 1000);
    window.addEventListener('pulse:insights', (e) => { R.state.insights = (e.detail && e.detail.insights) || []; paint(); });
    if (Array.isArray(window._whInsights)) R.state.insights = window._whInsights;
    window.addEventListener('pulse:voice', (e) => { const s = (e.detail || {}).state; R.el && R.el.querySelectorAll('.pr-orb').forEach(o => { o.classList.toggle('listening', s === 'listening' || s === 'hearing'); o.classList.toggle('speaking', s === 'speaking' || s === 'thinking'); }); const d = R.el && R.el.querySelector('[data-voice]'), t = R.el && R.el.querySelector('[data-voice-txt]'); if (d) d.classList.toggle('on', !!s && s !== 'off' && s !== 'error'); if (t) t.textContent = s && s !== 'off' ? (s === 'speaking' ? 'Speaking' : 'Listening') : 'Pulse'; });
    const spk = document.getElementById('pa-spoken'); if (spk) new MutationObserver(paint).observe(spk, { attributes: true, attributeFilter: ['class'] });
    const bar = document.getElementById('pulse-bar'); if (bar) new MutationObserver(() => { if (R.el) R.el.classList.toggle('hidden', !bar.classList.contains('visible')); }).observe(bar, { attributes: true, attributeFilter: ['class'] });
    const strips = () => { const t = document.getElementById('pt-strip'), m = document.getElementById('pm-strip'); if (t && !t._prObs) { t._prObs = new MutationObserver(paint); t._prObs.observe(t, { childList: true, subtree: true, characterData: true }); } if (m && !m._prObs) { m._prObs = new MutationObserver(paint); m._prObs.observe(m, { childList: true, subtree: true, characterData: true }); } };
    strips(); setInterval(strips, 2000);
    window.addEventListener('resize', layout);
    window.addEventListener('tenancy:ready', () => setTimeout(paint, 0));
    document.addEventListener('visibilitychange', () => { if (!document.hidden) paint(); });
  }
  // Spend line (VelOzity admins only — the route is 403 for everyone else, and the line stays hidden).
  let spendTimer = null, spendAllowed = true;
  async function spend() {
    if (!R.el || !spendAllowed) return;
    try {
      const base = (document.querySelector('meta[name="api-base"]')?.content || '').replace(/\/+$/, '');
      let token = null; if (window.Clerk?.session) { try { token = await window.Clerk.session.getToken(); } catch (_) {} }
      if (!token) return;
      const r = await fetch(base + '/pulse/usage?days=7', { headers: { Authorization: 'Bearer ' + token } });
      if (r.status === 403 || r.status === 401) { spendAllowed = false; return; }
      if (!r.ok) return;
      const u = await r.json(); const el = R.el.querySelector('[data-spend]');
      const usd = (v) => '$' + (Number(v) || 0).toFixed(2);
      // 19 Dec: the spend line left the page; it lives on the eyebrow's tooltip (and the data-spend element, hidden) for anyone who wants it
      el.innerHTML = `Pulse today <b>${usd(u.today.usd)}</b> · ${u.today.calls || 0} call${u.today.calls === 1 ? '' : 's'} · 7-day avg <b>${usd(u.avg_per_day_usd)}</b>${u.today.cache_hit ? ` · cache ${u.today.cache_hit}%` : ''}`;
      const tip = `Pulse today ${usd(u.today.usd)} · ${u.today.calls || 0} calls · 7-day avg ${usd(u.avg_per_day_usd)}` + ((u.by_feature || []).length ? '\n' + u.by_feature.map(f => `${f.feature}: ${usd(f.usd)} (${f.calls})`).join('\n') : '');
      el.title = tip; const eb = R.el.querySelector('[data-eyebrow]'); if (eb) eb.title = tip;
    } catch (_) {}
  }
  function scheduleSpend() { clearTimeout(spendTimer); spendTimer = setTimeout(spend, 4000); emptyState(); }
  // Conversational opens as a welcome when nothing has been said yet, and becomes a chat once it has.
  function emptyState() { if (!R.el) return; const chat = document.getElementById('pulse-chat'); const empty = !chat || !chat.querySelector('.pulse-msg'); R.el.classList.toggle('pr-empty', empty); if (!empty && R.state.greet) { R.state.greet = false; paint(); } }
  function compactHeader() {
    if (!R.state.ui || R.state.ui.header === false) return;
    document.body.classList.add('pr-hdr');
    const info = document.querySelector('.pn-user-info'); if (!info || document.getElementById('pr-user-menu')) return;
    const menu = document.createElement('div'); menu.id = 'pr-user-menu';
    const meta = info.querySelector('.pn-user-meta'), out = document.querySelector('.pn-signout');
    if (meta) menu.appendChild(meta); if (out) menu.appendChild(out);
    info.appendChild(menu);
    info.onclick = (e) => { if (e.target.closest('#pr-user-menu')) { setTimeout(() => menu.classList.remove('open'), 0); return; } menu.classList.toggle('open'); };
    document.addEventListener('click', (e) => { if (!e.target.closest('.pn-user-info')) menu.classList.remove('open'); });
  }

  async function uiSwitches() {
    try {
      const base = (document.querySelector('meta[name="api-base"]')?.content || '').replace(/\/+$/, '');
      let token = null; if (window.Clerk?.session) { try { token = await window.Clerk.session.getToken(); } catch (_) {} }
      if (!token) return null;
      const r = await fetch(base + '/pulse/ui', { headers: { Authorization: 'Bearer ' + token } });
      return r.ok ? await r.json() : null;
    } catch (_) { return null; }
  }
  function enable() {
    if (R.state.on) return;
    build(); if (!adopt()) return;
    R.state.on = true; R.state.page = pageKey();
    R.el.classList.toggle('collapsed', R.state.collapsed);
    // Tasks and meetings start folded in the rail; the minis above open them.
    ['pt-strip', 'pm-strip'].forEach(id => { const el = document.getElementById(id); if (el && el.classList.contains('open')) { const h = el.querySelector('.pt-head, .pm-head'); if (h) h.click(); else el.classList.remove('open'); } });
    const bar = document.getElementById('pulse-bar'); R.el.classList.toggle('hidden', !(bar && bar.classList.contains('visible')));
    layout(); paint(); compactHeader(); buildLayoutToggle();
    setTimeout(greetIfNew, 400);
    spend(); setInterval(spend, 5 * 60 * 1000);
    const chat = document.getElementById('pulse-chat'); if (chat) new MutationObserver(scheduleSpend).observe(chat, { childList: true });
    console.log('[pulse-rail] v14 on');
  }
  function disable() { if (!R.state.on) return; release(); R.state.on = false; document.body.classList.remove('pr-on', 'pr-overlay', 'pr-hdr', 'pr-focus'); if (R.el) R.el.classList.add('hidden'); }

  let tries = 0;
  async function init() {
    // Wait for the host page's bar and the modules that decorate it, then for sign-in (the
    // switch endpoint needs a token). Default is on; PULSE_RAIL=off turns it off after the
    // first successful read, so a server-side off never leaves the bottom bar unusable.
    const ready = document.getElementById('pulse-bar') && document.getElementById('pulse-panel') && document.getElementById('ptg-wrap');
    if (!ready) { if (++tries < 80) return setTimeout(init, 250); }
    observe();
    let ui = null; for (let i = 0; i < 40 && !ui; i++) { ui = await uiSwitches(); if (!ui) await new Promise(r => setTimeout(r, 1500)); }
    R.state.ui = ui || { rail: true, header: true };
    let localOff = false; try { localOff = localStorage.getItem('pulse_rail') === 'off'; } catch (_) {}
    if (R.state.ui.rail === false || localOff) { console.log('[pulse-rail] off (' + (localOff ? 'local' : 'PULSE_RAIL') + ')'); return; }
    // The saved layout (or the role default) decides how the rail opens; a drag during the session is not saved.
    const prefs = await loadPrefs(); R.state.prefs = prefs;
    enable();
    if (prefs && prefs.prefs && LAYOUTS.includes(prefs.prefs.layout)) applyLayout(prefs.prefs.layout, false);
  }
  // ask(q): open the rail on this page with a question ready to send — the dashboard's "Ask" on a tile
  function ask(q) { try { if (!R.state.on) enable(); if (R.state.collapsed) setCollapsed(false); if (R.el) R.el.classList.remove('hidden'); if (layoutOf() === 'dashboard') applyLayout('half', false); } catch (_) {} setTimeout(() => prefill(q), 60); }
  Object.assign(R, { setCollapsed, setSize, setPin, refresh: paint, page: pageKey, enable, disable, fire, applyLayout, layoutOf, loadPrefs, ask, prefill, openBrief, closeBrief, greetIfNew });
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', init); else init();
})();
