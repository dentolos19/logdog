import { useEffect, useRef } from "react";

const SCRIPT_URL = "https://challenges.cloudflare.com/turnstile/v0/api.js?render=explicit";

type Turnstile = {
  render: (
    container: HTMLElement,
    options: {
      sitekey: string;
      callback: (token: string) => void;
      "error-callback": () => void;
      "expired-callback": () => void;
    },
  ) => string;
  remove: (widgetId: string) => void;
};

declare global {
  interface Window {
    turnstile?: Turnstile;
  }
}

let script: Promise<Turnstile> | undefined;

function loadTurnstile() {
  script ??= new Promise<Turnstile>((resolve, reject) => {
    const element = document.createElement("script");
    element.src = SCRIPT_URL;
    element.async = true;
    element.onload = () => (window.turnstile ? resolve(window.turnstile) : reject(new Error("Turnstile is missing.")));
    element.onerror = () => {
      script = undefined;
      reject(new Error("Turnstile failed to load."));
    };
    document.head.appendChild(element);
  });
  return script;
}

/** A Cloudflare Turnstile challenge. `onToken` receives the token when solved and `null` when it expires or fails. */
export function Turnstile({ onToken }: { onToken: (token: string | null) => void }) {
  const container = useRef<HTMLDivElement>(null);
  const callback = useRef(onToken);
  callback.current = onToken;

  useEffect(() => {
    let widgetId: string | undefined;
    let turnstile: Turnstile | undefined;
    let cancelled = false;

    loadTurnstile()
      .then((loaded) => {
        if (cancelled || !container.current) return;
        turnstile = loaded;
        widgetId = loaded.render(container.current, {
          sitekey: import.meta.env.VITE_TURNSTILE_SITE_KEY as string,
          callback: (token) => callback.current(token),
          "error-callback": () => callback.current(null),
          "expired-callback": () => callback.current(null),
        });
      })
      .catch(() => callback.current(null));

    return () => {
      cancelled = true;
      if (turnstile && widgetId) turnstile.remove(widgetId);
    };
  }, []);

  // The widget is 65px tall. Holding that height keeps the button below from moving when it loads.
  return <div className={"min-h-[65px]"} ref={container} />;
}
