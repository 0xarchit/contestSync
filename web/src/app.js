import './style.css';
import { gsap } from 'gsap';
import { ScrollTrigger } from 'gsap/ScrollTrigger';
import Lenis from 'lenis';

gsap.registerPlugin(ScrollTrigger);

let lenis;
let csrfToken = "";

const STATIC_PLATFORMS = ["leetcode", "codeforces", "codechef", "atcoder", "hackerrank", "geeksforgeeks", "code360"];
const PLATFORM_COLORS = {
  leetcode: "var(--platform-leetcode)",
  codeforces: "var(--platform-codeforces)",
  codechef: "var(--platform-codechef)",
  atcoder: "var(--platform-atcoder)",
  hackerrank: "var(--platform-hackerrank)",
  geeksforgeeks: "var(--platform-gfg)",
  code360: "var(--platform-code360)",
};

function renderPlatformCheckboxes(container, platforms, selected) {
  if (!container) return;
  container.innerHTML = "";
  if (!platforms || platforms.length === 0) {
    const empty = document.createElement("div");
    empty.className = "loading-state";
    empty.textContent = "No platforms available right now. Please reload the page.";
    container.appendChild(empty);
    return;
  }
  platforms.forEach((p) => {
    const label = document.createElement("label");
    label.className = "platform-item";
    label.innerHTML = `
      <input type="checkbox" name="platform">
      <div class="custom-checkbox"></div>
      <div class="p-dot"></div>
      <span class="p-label"></span>
    `;
    const input = label.querySelector("input");
    input.value = p;
    input.checked = selected.includes(p);
    label.querySelector(".p-dot").style.background = PLATFORM_COLORS[p] || "var(--text-dim)";
    label.querySelector(".p-label").textContent = p.charAt(0).toUpperCase() + p.slice(1);
    container.appendChild(label);
  });
}

function initApp() {
  console.log("ContestSync: Initializing App...");

  const path = window.location.pathname;
  const isPreferencesPage = path.includes("preferences");

  if (isPreferencesPage) {
    initPreferences();
    return;
  }

  const rm = window.matchMedia("(prefers-reduced-motion: reduce)").matches;

  if (!rm) {
    console.log("ContestSync: Starting Lenis...");
    lenis = new Lenis({
      duration: 1.2,
      easing: (t) => Math.min(1, 1.001 - Math.pow(2, -10 * t)),
      smoothWheel: true,
      wheelMultiplier: 1,
      touchMultiplier: 2,
    });

    gsap.ticker.add((t) => {
      lenis.raf(t * 1000);
    });
    gsap.ticker.lagSmoothing(0);

    lenis.on("scroll", () => {
      ScrollTrigger.update();
    });
  }

  const heroContent = document.querySelectorAll(
    ".hero-content > *, .hero-visual",
  );
  if (heroContent.length > 0) {
    gsap.set(heroContent, { visibility: "visible" });

    let heroTl = gsap.timeline({
      delay: 0.2,
      onComplete: () => ScrollTrigger.refresh(),
    });

    heroTl
      .from(".badge", { opacity: 0, y: 20, duration: 0.6, ease: "power3.out" })
      .from(
        ".hero-title .line",
        { opacity: 0, y: 60, stagger: 0.12, duration: 0.9, ease: "expo.out" },
        "-=0.4",
      )
      .from(
        ".hero-subtext",
        { opacity: 0, y: 20, duration: 0.6, ease: "power3.out" },
        "-=0.6",
      )
      .from(
        ".hero-actions",
        { opacity: 0, y: 20, duration: 0.6, ease: "power3.out" },
        "-=0.4",
      )
      .from(
        ".hero-visual",
        { opacity: 0, x: 40, scale: 0.95, duration: 1, ease: "expo.out" },
        "-=0.7",
      );
  }

  if (!rm) {
    if (document.querySelector(".hero-bg")) {
      gsap.to(".hero-bg", {
        y: 100,
        ease: "none",
        scrollTrigger: {
          trigger: ".hero",
          start: "top top",
          end: "bottom top",
          scrub: true,
        },
      });
    }
    if (document.querySelector(".hero-visual")) {
      gsap.to(".hero-visual", {
        y: -100,
        ease: "none",
        scrollTrigger: {
          trigger: ".hero",
          start: "top top",
          end: "bottom top",
          scrub: true,
        },
      });
    }
  }

  let si = document.querySelector(".scroll-indicator");
  if (si) {
    ScrollTrigger.create({
      trigger: ".hero",
      start: "top top+=50",
      onEnter: () => si.classList.add("is-hidden"),
      onLeaveBack: () => si.classList.remove("is-hidden"),
    });
  }

  if (document.querySelector(".problem-card")) {
    gsap.from(".problem-card", {
      opacity: 0,
      y: 50,
      stagger: 0.15,
      duration: 0.8,
      ease: "power4.out",
      scrollTrigger: { trigger: ".problem", start: "top 80%" },
    });
  }

  if (!rm && document.querySelector(".solution")) {
    let solTl = gsap.timeline({
      scrollTrigger: {
        trigger: ".solution",
        start: "top top",
        end: "+=400%",
        pin: true,
        scrub: 1,
        anticipatePin: 1,
      },
    });

    let steps = document.querySelectorAll(".step");
    let lineFgs = document.querySelectorAll(".line-fg");

    steps.forEach((step, i) => {
      solTl.to(
        step,
        {
          opacity: 1,
          duration: 1,
          onStart: () => step.classList.add("active"),
          onReverseComplete: () => step.classList.remove("active"),
        },
        i * 2.5,
      );

      if (lineFgs[i]) {
        solTl.to(
          lineFgs[i],
          {
            attr: { "stroke-dashoffset": 0 },
            duration: 1.5,
          },
          i * 2.5 + 0.8,
        );
      }
    });
  }

  if (document.querySelector(".platform-card")) {
    gsap.from(".platform-card", {
      opacity: 0,
      scale: 0.9,
      y: 30,
      stagger: 0.08,
      duration: 0.8,
      ease: "back.out(1.2)",
      scrollTrigger: { trigger: ".platforms", start: "top 85%" },
    });
  }

  if (document.querySelector(".fake-calendar")) {
    gsap.from(".fake-calendar", {
      opacity: 0,
      y: 60,
      scale: 0.95,
      duration: 1.2,
      ease: "expo.out",
      scrollTrigger: {
        trigger: ".calendar-preview",
        start: "top 75%",
        onEnter: () => {
          gsap.to(".event", {
            opacity: 1,
            scaleY: 1,
            stagger: 0.12,
            duration: 0.7,
            ease: "power4.out",
          });
          document.querySelector(".fake-calendar")?.classList.add("shimmer");
        },
      },
    });
  }

  document.querySelectorAll(".txt-reveal").forEach((el) => {
    ScrollTrigger.create({
      trigger: el,
      start: "top 90%",
      onEnter: () => el.classList.add("filled"),
      onLeaveBack: () => el.classList.remove("filled"),
    });
  });

  document.querySelectorAll(".reveal-wrap").forEach((w) => {
    let child = w.firstElementChild;
    if (child) {
      gsap.from(child, {
        y: 100,
        duration: 1,
        ease: "power4.out",
        scrollTrigger: { trigger: w, start: "top 95%" },
      });
    }
  });

  document.querySelectorAll('a[href^="#"]').forEach((a) => {
    a.addEventListener("click", (e) => {
      e.preventDefault();
      let target = document.querySelector(a.getAttribute("href"));
      if (target) {
        if (lenis) lenis.scrollTo(target);
        else target.scrollIntoView({ behavior: "smooth" });
      }
    });
  });

  fetch("/me", { credentials: "same-origin" })
    .then((res) => {
      if (res.ok) {
        document.querySelectorAll('a[href="/auth/google"]').forEach((btn) => {
          btn.href = "preferences";
          btn.innerHTML =
            'Go to Preferences <svg class="icon-ext" width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.5" stroke-linecap="round" stroke-linejoin="round"><line x1="5" y1="12" x2="19" y2="12"></line><polyline points="12 5 19 12 12 19"></polyline></svg>';
        });
      }
    })
    .catch((err) => console.error(err));

  ScrollTrigger.refresh();
}

async function initPreferences() {
  console.log("ContestSync: Initializing Preferences...");
  let card = document.querySelector(".pref-card");
  if (card)
    gsap.fromTo(
      card,
      { opacity: 0, y: 20 },
      { opacity: 1, y: 0, duration: 0.5, ease: "power3.out" },
    );

  let container = document.getElementById("platforms-list");
  let existingPlatforms = [];
  let hasCalendarAccess = true;
  let prefsLoaded = false;

  const stopFeedSkeleton = (message) => {
    const feedInput = document.getElementById("ical-feed-input");
    if (feedInput && feedInput.classList.contains("skeleton-input")) {
      feedInput.classList.remove("skeleton-input");
      feedInput.removeAttribute("aria-busy");
      if (message) feedInput.placeholder = message;
    }
  };

  // Skeleton placeholders stay up until real data arrives, so the page never
  // flashes a wrong "everything selected" state or a loading label.
  try {
    const [meRes, pRes] = await Promise.all([
      fetch("/me", { credentials: "same-origin" }),
      fetch("/platforms", { credentials: "same-origin" })
    ]);

    let available = STATIC_PLATFORMS;
    if (pRes && pRes.ok) {
      const platformData = await pRes.json().catch(() => null);
      if (platformData && Array.isArray(platformData.platforms) && platformData.platforms.length > 0) {
        available = platformData.platforms;
      }
    }

    if (meRes.ok) {
      let me = await meRes.json();
      prefsLoaded = true;
      csrfToken = me.csrf_token || "";
      let emailEl = document.getElementById("user-email");
      if (emailEl && me.email) emailEl.textContent = me.email;
      existingPlatforms = me.platforms || [];

      let useDedicatedCheckbox = document.getElementById("use-dedicated");
      if (useDedicatedCheckbox) {
        useDedicatedCheckbox.checked = !!me.use_dedicated;
      }

      if (me.ical_feed_url) {
        let fullFeedURL = "";
        try {
          let parsed = new URL(me.ical_feed_url, window.location.origin);
          if (parsed.protocol.toLowerCase() === "http:" || parsed.protocol.toLowerCase() === "https:") {
            fullFeedURL = parsed.href;
          } else {
            fullFeedURL = window.location.origin + (me.ical_feed_url.startsWith("/") ? "" : "/") + me.ical_feed_url;
          }
        } catch {
          fullFeedURL = window.location.origin + (me.ical_feed_url.startsWith("/") ? "" : "/") + me.ical_feed_url;
        }

        let feedInput = document.getElementById("ical-feed-input");
        if (feedInput) {
          feedInput.value = fullFeedURL;
          feedInput.setAttribute("value", fullFeedURL);
        }
        stopFeedSkeleton("");

        let copyBtn = document.getElementById("copy-ical-btn");
        if (copyBtn) {
          copyBtn.onclick = () => {
            let statusEl = document.getElementById("copy-ical-status");
            const notifySuccess = () => {
              if (statusEl) {
                statusEl.textContent = "✓ Feed URL copied to clipboard!";
                statusEl.style.color = "var(--accent-primary)";
                setTimeout(() => { statusEl.textContent = ""; }, 3000);
              }
            };
            const notifyError = () => {
              if (statusEl) {
                statusEl.textContent = "⚠ Failed to copy URL";
                statusEl.style.color = "#ef4444";
                setTimeout(() => { statusEl.textContent = ""; }, 3000);
              }
            };

            if (navigator && navigator.clipboard && typeof navigator.clipboard.writeText === "function") {
              navigator.clipboard.writeText(fullFeedURL).then(notifySuccess).catch(() => {
                if (feedInput) {
                  feedInput.select();
                  let successful = false;
                  try {
                    successful = document.execCommand("copy");
                  } catch {
                    successful = false;
                  }
                  if (successful) notifySuccess();
                  else notifyError();
                } else {
                  notifyError();
                }
              });
            } else if (feedInput) {
              feedInput.select();
              let successful = false;
              try {
                successful = document.execCommand("copy");
              } catch {
                successful = false;
              }
              if (successful) notifySuccess();
              else notifyError();
            } else {
              notifyError();
            }
          };
        }
      } else {
        stopFeedSkeleton("No feed link available");
      }

      hasCalendarAccess = !me.refresh_token_missing;
      // A stored "no calendar access" flag can be stale. If we do have a
      // refresh token, ask the backend to validate it for real (this also
      // heals the stored flag when Google confirms the grant).
      if (hasCalendarAccess && me.has_calendar_access === false) {
        try {
          const vRes = await fetch("/auth/calendar/validate", { credentials: "same-origin" });
          if (vRes.ok) {
            const v = await vRes.json();
            hasCalendarAccess = v.valid === true;
          }
        } catch (e) {
          // Network hiccup: don't block the user on it.
          console.warn("Calendar validation check failed", e);
        }
      }
      let submitBtn = document.querySelector('#pref-form button[type="submit"]');

      if (!hasCalendarAccess) {
        let warningEl = document.getElementById("permission-warning");
        if (warningEl) warningEl.style.display = "block";
        if (submitBtn) submitBtn.textContent = "Save Preferences";
      }
    } else if (meRes.status === 401) {
      window.location.href = "/auth/google";
      return;
    } else {
      stopFeedSkeleton("Feed link unavailable");
      showToast("Could not load your preferences. Please reload the page.", "error");
    }

    renderPlatformCheckboxes(container, available, existingPlatforms);
  } catch (e) {
    console.error("Pref: init fetch failed", e);
    stopFeedSkeleton("Feed link unavailable");
    renderPlatformCheckboxes(container, STATIC_PLATFORMS, existingPlatforms);
    showToast("Could not load your preferences. Please check your connection.", "error");
  }

  let form = document.getElementById("pref-form");
  if (form) {
    form.addEventListener("submit", async (e) => {
      e.preventDefault();
      if (!prefsLoaded) {
        showToast("Your preferences could not be loaded. Reload the page before saving.", "error");
        return;
      }
      let submitBtn = form.querySelector('button[type="submit"]');
      let isSaveOnly = submitBtn && submitBtn.textContent.trim() === "Save Preferences";
      submitBtn.disabled = true;
      submitBtn.textContent = isSaveOnly ? "Saving..." : "Syncing...";

      let captchaResponse = "";
      if (window.hcaptcha && typeof hcaptcha.getResponse === "function") {
        captchaResponse = hcaptcha.getResponse();
      }
      if (!captchaResponse) {
        showToast("Please complete the CAPTCHA challenge.", "error");
        submitBtn.disabled = false;
        submitBtn.textContent = isSaveOnly ? "Save Preferences" : "Save & Trigger Sync";
        return;
      }

      let selected = Array.from(
        document.querySelectorAll('input[name="platform"]:checked'),
      ).map((i) => i.value);
      let useDedicated = false;
      let useDedicatedCheckbox = document.getElementById("use-dedicated");
      if (useDedicatedCheckbox) {
        useDedicated = useDedicatedCheckbox.checked;
      }
      try {
        let res = await securePost("/preferences", {
          platforms: selected,
          use_dedicated: useDedicated,
          "h-captcha-response": captchaResponse,
        });
        if (window.hcaptcha) hcaptcha.reset();
        if (res) {
          if (res.changed && hasCalendarAccess) {
            try {
              let syncRes = await securePost("/sync", {});
              if (syncRes && syncRes.status === "rate_limited") {
                showSuccess(
                  "Preferences updated! Sync is rate-limited.",
                  "Since you synced recently, your new choices will be automatically updated on the next hourly schedule.",
                );
              } else {
                showSuccess(
                  "Preferences saved and sync queued!",
                  "Your calendar is being updated with the new platform selections.",
                );
              }
            } catch (syncErr) {
              showSuccess(
                "Preferences saved successfully.",
                "Calendar updates will apply automatically on the next scheduled run.",
              );
            }
          } else {
            showSuccess(
              "Preferences saved!",
              hasCalendarAccess
                ? "Your selections are already up to date. No new sync required."
                : "Your platform selections have been updated for your private iCal Feed.",
            );
          }
        }
      } catch (err) {
        if (window.hcaptcha) hcaptcha.reset();
        showToast(err.message || "An error occurred.", "error");
      } finally {
        submitBtn.disabled = false;
        submitBtn.textContent = isSaveOnly ? "Save Preferences" : "Save & Trigger Sync";
      }
    });
  }

  let delBtn = document.getElementById("delete-account-btn");
  if (delBtn) {
    delBtn.addEventListener("click", async () => {
      const deleteGoogleData = !!document.getElementById("delete-google-data")?.checked;
      let confirmMsg = "Are you sure? This will remove all your data and stop calendar syncing.";
      if (deleteGoogleData) {
        confirmMsg += "\n\nThis will ALSO delete your ContestSync calendar and all synced events from your Google Calendar, and revoke app access permanently.";
      }
      if (confirm(confirmMsg)) {
        try {
          const res = await fetch(`/account?delete_google_data=${deleteGoogleData}`, {
            method: "DELETE",
            headers: { "X-CSRF-Token": getCSRFToken() },
            credentials: "same-origin",
          });
          if (res.ok) {
            window.location.href = "/";
          } else {
            const data = await res.json().catch(() => ({}));
            alert(`Failed to delete account: ${data.error || res.statusText}`);
          }
        } catch (err) {
          console.error("Delete failed", err);
        }
      }
    });
  }
}

async function securePost(url, body) {
  let res = await fetch(url, {
    method: "POST",
    headers: {
      "Content-Type": "application/json",
      "X-CSRF-Token": getCSRFToken(),
    },
    credentials: "same-origin",
    body: JSON.stringify(body),
  });
  if (!res.ok) {
    let e = await res.json().catch(() => ({ error: "request failed" }));
    throw new Error(e.error || `Request failed (${res.status})`);
  }
  return res.json();
}

function getCSRFToken() {
  return csrfToken;
}

function showSuccess(message, subMessage) {
  let card = document.querySelector(".pref-card");
  if (!card) return;

  let mainMsg = message || "Your sync request has been added to the queue.";
  let subMsg =
    subMessage ||
    "Contests will appear in your Google Calendar within a few minutes.";

  gsap.to(card, {
    opacity: 0,
    y: -20,
    duration: 0.4,
    onComplete: () => {
      card.innerHTML = `
                <div class="success-state centered">
                    <div style="margin-bottom:1.5rem;">
                        <svg width="56" height="56" viewBox="0 0 24 24" fill="none" stroke="var(--accent-cyan)" stroke-width="2.5" stroke-linecap="round" stroke-linejoin="round">
                            <polyline points="20 6 9 17 4 12"></polyline>
                        </svg>
                    </div>
                    <h1>You're all set.</h1>
                    <p class="success-main"></p>
                    <p class="success-sub" style="margin-top:0.5rem; font-size:var(--t-label); color:var(--text-dim);"></p>
                    <div style="display:flex; gap:1rem; justify-content:center; flex-wrap:wrap; margin-top:1.5rem;">
                        <a href="https://calendar.google.com" target="_blank" rel="noopener noreferrer" class="btn btn-primary">
                            Open Google Calendar
                        </a>
                        <a href="/" class="btn btn-ghost" style="padding:1rem 1.5rem; border:1px solid var(--bg-border); border-radius:8px;">
                            ← Back to Home
                        </a>
                    </div>
                </div>
            `;
      // Insert messages as text, not HTML.
      card.querySelector(".success-main").textContent = mainMsg;
      card.querySelector(".success-sub").textContent = subMsg;
      gsap.fromTo(
        card,
        { opacity: 0, y: 20 },
        { opacity: 1, y: 0, duration: 0.5, ease: "power3.out" },
      );
    },
  });
}

function showToast(message, type = "success") {
  let container = document.querySelector(".toast-container");
  if (!container) {
    container = document.createElement("div");
    container.className = "toast-container";
    document.body.appendChild(container);
  }

  let toast = document.createElement("div");
  toast.className = `toast toast-${type}`;

  let icon = "";
  if (type === "success") {
    icon = `<svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.5" stroke-linecap="round" stroke-linejoin="round"><polyline points="20 6 9 17 4 12"/></svg>`;
  } else if (type === "error") {
    icon = `<svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.5" stroke-linecap="round" stroke-linejoin="round"><circle cx="12" cy="12" r="10"/><line x1="15" y1="9" x2="9" y2="15"/><line x1="9" y1="9" x2="15" y2="15"/></svg>`;
  } else if (type === "info") {
    icon = `<svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.5" stroke-linecap="round" stroke-linejoin="round"><circle cx="12" cy="12" r="10"/><line x1="12" y1="16" x2="12" y2="12"/><line x1="12" y1="8" x2="12.01" y2="8"/></svg>`;
  }

  toast.innerHTML = `
    <span class="toast-icon">${icon}</span>
    <span class="toast-message"></span>
  `;
  // Server-provided messages are inserted as text, never as HTML.
  toast.querySelector(".toast-message").textContent = message;
  container.appendChild(toast);

  gsap.fromTo(
    toast,
    { opacity: 0, y: 20, scale: 0.9 },
    { opacity: 1, y: 0, scale: 1, duration: 0.4, ease: "power3.out" },
  );

  setTimeout(() => {
    gsap.to(toast, {
      opacity: 0,
      y: -20,
      scale: 0.9,
      duration: 0.4,
      ease: "power3.in",
      onComplete: () => toast.remove(),
    });
  }, 4000);
}

function initGlobalInteractivity() {
  let grid = document.querySelector(".hc-grid");
  if (!grid) {
    grid = document.createElement("div");
    grid.className = "hc-grid";
    document.body.prepend(grid);
  }
  let vignette = document.querySelector(".hc-vignette");
  if (!vignette) {
    vignette = document.createElement("div");
    vignette.className = "hc-vignette";
    document.body.prepend(vignette);
  }
  let scanlines = document.querySelector(".hc-scanlines");
  if (!scanlines) {
    scanlines = document.createElement("div");
    scanlines.className = "hc-scanlines";
    document.body.prepend(scanlines);
  }

  if (window.matchMedia("(hover: hover)").matches) {
    let cursor = document.querySelector(".custom-cursor");
    if (!cursor) {
      cursor = document.createElement("div");
      cursor.className = "custom-cursor";
      document.body.appendChild(cursor);
    }
    let cursorDot = document.querySelector(".custom-cursor-dot");
    if (!cursorDot) {
      cursorDot = document.createElement("div");
      cursorDot.className = "custom-cursor-dot";
      document.body.appendChild(cursorDot);
    }

    document.addEventListener("mousemove", (e) => {
      gsap.to(cursor, {
        x: e.clientX,
        y: e.clientY,
        duration: 0.3,
        ease: "power2.out",
      });
      gsap.to(cursorDot, { x: e.clientX, y: e.clientY, duration: 0.05 });
    });

    document.addEventListener("mousedown", () => {
      gsap.to(cursor, { scale: 0.8, duration: 0.1 });
    });

    document.addEventListener("mouseup", () => {
      gsap.to(cursor, { scale: 1, duration: 0.15 });
    });

    const addHoverListeners = () => {
      document
        .querySelectorAll(
          'a, button, .btn, .platform-card, .platform-item, .custom-checkbox, input[type="checkbox"]',
        )
        .forEach((el) => {
          if (!el.dataset.cursorBound) {
            el.dataset.cursorBound = "true";
            el.addEventListener("mouseenter", () =>
              cursor.classList.add("hover"),
            );
            el.addEventListener("mouseleave", () =>
              cursor.classList.remove("hover"),
            );
          }
        });
    };

    addHoverListeners();
    setInterval(addHoverListeners, 1000);
  }

  document.querySelectorAll(".platform-card").forEach((card) => {
    let rect = null;
    card.addEventListener("pointerenter", () => {
      rect = card.getBoundingClientRect();
    });
    card.addEventListener("mousemove", (e) => {
      if (!rect) rect = card.getBoundingClientRect();
      const x = e.clientX - rect.left;
      const y = e.clientY - rect.top;
      card.style.setProperty("--mx", `${x}px`);
      card.style.setProperty("--my", `${y}px`);

      const tiltX = x - rect.width / 2;
      const tiltY = y - rect.height / 2;
      gsap.to(card, {
        rotateY: tiltX * 0.08,
        rotateX: -tiltY * 0.08,
        duration: 0.3,
        ease: "power2.out",
      });
    });

    card.addEventListener("mouseleave", () => {
      rect = null;
      gsap.to(card, {
        rotateY: 0,
        rotateX: 0,
        duration: 0.5,
        ease: "power2.out",
      });
    });
  });
}

function initFAQ() {
  document.querySelectorAll(".faq-item").forEach((item) => {
    const btn = item.querySelector(".faq-q");
    if (!btn) return;
    btn.addEventListener("click", () => {
      const isOpen = item.classList.contains("open");
      document.querySelectorAll(".faq-item").forEach((i) => {
        i.classList.remove("open");
        const q = i.querySelector(".faq-q");
        if (q) q.setAttribute("aria-expanded", "false");
      });
      if (!isOpen) {
        item.classList.add("open");
        btn.setAttribute("aria-expanded", "true");
      }
    });
  });
}

async function fetchGitHubStars() {
  const elMain = document.getElementById("github-stars-count");
  const elAbout = document.getElementById("github-stars-count-about");
  if (!elMain && !elAbout) return;
  const fallback = () => {
    if (elMain) elMain.textContent = "--";
    if (elAbout) elAbout.textContent = "--";
  };
  try {
    const res = await fetch(
      "https://api.github.com/repos/0xarchit/contestSync",
    );
    if (res.ok) {
      const data = await res.json();
      if (data && typeof data.stargazers_count === "number") {
        if (elMain) elMain.textContent = data.stargazers_count;
        if (elAbout) elAbout.textContent = data.stargazers_count;
      } else {
        fallback();
      }
    } else {
      fallback();
    }
  } catch (e) {
    console.error(e);
    fallback();
  }
}

function queueGitHubStars() {
  if ("requestIdleCallback" in window) {
    requestIdleCallback(fetchGitHubStars);
  } else {
    setTimeout(fetchGitHubStars, 1);
  }
}

window.addEventListener("DOMContentLoaded", () => {
  initApp();
  initGlobalInteractivity();
  initFAQ();
  queueGitHubStars();
});
