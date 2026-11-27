import {
  createContext,
  useCallback,
  useContext,
  useEffect,
  useMemo,
  useState,
  type ReactNode,
} from "react";
import { ApiError, getBff, postBff } from "./api";
import type { Session } from "./types";

interface AuthContextValue {
  session: Session | null;
  loading: boolean;
  error: string | null;
  login: (username: string, password: string) => Promise<void>;
  logout: () => Promise<void>;
  refresh: () => Promise<void>;
}

const AuthContext = createContext<AuthContextValue | null>(null);

export function AuthProvider({ children }: { children: ReactNode }) {
  const [session, setSession] = useState<Session | null>(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);

  const refresh = useCallback(async () => {
    setLoading(true);
    setError(null);
    try {
      setSession(await getBff<Session>("/bff/auth/session"));
    } catch (reason) {
      if (reason instanceof ApiError && reason.status === 401) {
        setSession(null);
      } else {
        setError(reason instanceof Error ? reason.message : "Could not verify the session.");
      }
    } finally {
      setLoading(false);
    }
  }, []);

  useEffect(() => {
    void refresh();
  }, [refresh]);

  useEffect(() => {
    const expire = () => {
      setSession(null);
      setError(null);
    };
    window.addEventListener("dashboard-session-expired", expire);
    return () => window.removeEventListener("dashboard-session-expired", expire);
  }, []);

  const login = useCallback(async (username: string, password: string) => {
    setError(null);
    const identity = await postBff<Session>("/bff/auth/login", { username, password });
    setSession(identity);
  }, []);

  const logout = useCallback(async () => {
    await postBff<void>("/bff/auth/logout");
    setSession(null);
    setError(null);
  }, []);

  const value = useMemo(
    () => ({ session, loading, error, login, logout, refresh }),
    [session, loading, error, login, logout, refresh],
  );
  return <AuthContext.Provider value={value}>{children}</AuthContext.Provider>;
}

export function useAuth() {
  const context = useContext(AuthContext);
  if (!context) throw new Error("useAuth must be used within AuthProvider.");
  return context;
}
