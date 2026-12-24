import { createContext, type ReactNode, startTransition, useCallback, useContext, useEffect, useState } from "react";
import { toast } from "sonner";

import {
  getMe,
  getSessionVersion,
  hasReadableTokens,
  login,
  logout,
  onSessionEnd,
  refreshTokens,
  register,
} from "#/lib/auth";

type AuthUser = {
  id: string;
  email: string;
  created_at: string;
};

/** Why nobody is signed in, when someone was. */
type SessionEnd = "expired" | "signed-out";

type AuthContextValue = {
  user: AuthUser | null;
  sessionEnd: SessionEnd | null;
  isLoading: boolean;
  isAuthenticated: boolean;
  signIn: (email: string, password: string) => Promise<void>;
  signUp: (email: string, password: string, turnstileToken: string) => Promise<void>;
  /** Resolves to whether the user is signed out. */
  signOut: () => Promise<boolean>;
  refreshSession: () => Promise<AuthUser | null>;
};

const AuthContext = createContext<AuthContextValue | null>(null);

export function AuthProvider({ children }: { children: ReactNode }) {
  const [user, setUser] = useState<AuthUser | null>(null);
  const [sessionEnd, setSessionEnd] = useState<SessionEnd | null>(null);
  const [isLoading, setIsLoading] = useState(true);

  useEffect(
    () =>
      onSessionEnd(() => {
        setSessionEnd("expired");
        setUser(null);
      }),
    [],
  );

  const fetchCurrentUser = useCallback(async () => {
    try {
      const me = await getMe();
      startTransition(() => setUser(me));
      return me;
    } catch {
      return null;
    }
  }, []);

  const refreshSession = useCallback(async () => {
    try {
      await refreshTokens();
    } catch {
      setUser(null);
      return null;
    }

    return fetchCurrentUser();
  }, [fetchCurrentUser]);

  useEffect(() => {
    const restore = async () => {
      // Without a session the answer is known, so a visitor's page does not ask the server. Tokens that scripts can
      // still read are replaced with hidden ones right away.
      const hadSession = getSessionVersion() !== null;
      const me = !hadSession
        ? null
        : ((hasReadableTokens() ? null : await fetchCurrentUser()) ?? (await refreshSession()));
      // The page below can still be hydrating. A transition waits for it, while a direct update would not match the
      // server's HTML and make React render the page again.
      startTransition(() => {
        if (me === null) {
          setUser(null);
          if (hadSession && getSessionVersion() === null) setSessionEnd("expired");
        }
        setIsLoading(false);
      });
    };

    restore();
  }, [fetchCurrentUser, refreshSession]);

  const signIn = useCallback(async (email: string, password: string) => {
    await login({ email, password });
    const me = await getMe();
    setSessionEnd(null);
    setUser(me);
  }, []);

  const signUp = useCallback(async (email: string, password: string, turnstileToken: string) => {
    await register({ email, password, turnstile_token: turnstileToken });
    await login({ email, password });
    const me = await getMe();
    setSessionEnd(null);
    setUser(me);
  }, []);

  const signOut = useCallback(async () => {
    try {
      await logout();
    } catch {
      // Only the server can clear the hidden cookies, so an unreachable one leaves the user signed in.
      if (getSessionVersion() !== null) {
        toast.error("Could not sign out. Check your connection and try again.");
        return false;
      }
    }
    setSessionEnd("signed-out");
    setUser(null);
    return true;
  }, []);

  return (
    <AuthContext.Provider
      value={{
        user,
        sessionEnd,
        isLoading,
        isAuthenticated: user !== null,
        signIn,
        signUp,
        signOut,
        refreshSession,
      }}
    >
      {children}
    </AuthContext.Provider>
  );
}

export function useAuth() {
  const context = useContext(AuthContext);
  if (context === null) {
    throw new Error("useAuth must be used inside <AuthProvider>.");
  }
  return context;
}
