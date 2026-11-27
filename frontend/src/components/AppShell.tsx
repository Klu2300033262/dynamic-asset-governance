import { useEffect, useRef, useState } from "react";
import {
  Activity,
  Boxes,
  Cable,
  ChartNoAxesCombined,
  ChevronRight,
  CircleHelp,
  ClipboardCheck,
  Database,
  GitBranch,
  GitCompare,
  LayoutDashboard,
  LogOut,
  Menu,
  Moon,
  Search,
  ShieldCheck,
  Sun,
  Workflow,
  X,
  type LucideIcon,
} from "lucide-react";
import type { FormEvent } from "react";
import { NavLink, Outlet, useNavigate } from "react-router-dom";
import { useAuth } from "../lib/auth";

interface NavigationItem {
  label: string;
  to: string;
  icon: LucideIcon;
}

const navigation: NavigationItem[] = [
  { label: "Overview", to: "/", icon: LayoutDashboard },
  { label: "Asset registry", to: "/assets", icon: Database },
  { label: "Discovery", to: "/discovery", icon: Boxes },
  { label: "Lineage", to: "/lineage", icon: GitBranch },
  { label: "Executions", to: "/executions", icon: Workflow },
  { label: "Reconciliation", to: "/reconciliation", icon: GitCompare },
  { label: "Monitoring", to: "/monitoring", icon: Activity },
  { label: "Repairs", to: "/repairs", icon: Cable },
  { label: "Governance reviews", to: "/reviews", icon: ClipboardCheck },
  { label: "Access & audit", to: "/access", icon: ShieldCheck },
];

export function AppShell() {
  const { session, logout } = useAuth();
  const navigate = useNavigate();
  const [mobileOpen, setMobileOpen] = useState(false);
  const [lightTheme, setLightTheme] = useState(false);
  const [search, setSearch] = useState("");
  const [signOutError, setSignOutError] = useState<string | null>(null);
  const menuButtonRef = useRef<HTMLButtonElement>(null);
  const closeButtonRef = useRef<HTMLButtonElement>(null);
  const mobilePanelRef = useRef<HTMLDivElement>(null);

  useEffect(() => {
    if (!mobileOpen) return;
    closeButtonRef.current?.focus();
    function handleKeyDown(event: KeyboardEvent) {
      if (event.key === "Escape") setMobileOpen(false);
      if (event.key === "Tab") {
        const focusable = mobilePanelRef.current?.querySelectorAll<HTMLElement>(
          'a[href], button:not([disabled]), input:not([disabled]), select:not([disabled]), textarea:not([disabled])',
        );
        if (!focusable?.length) return;
        const first = focusable[0];
        const last = focusable[focusable.length - 1];
        if (event.shiftKey && document.activeElement === first) {
          event.preventDefault();
          last.focus();
        } else if (!event.shiftKey && document.activeElement === last) {
          event.preventDefault();
          first.focus();
        }
      }
    }
    document.addEventListener("keydown", handleKeyDown);
    return () => {
      document.removeEventListener("keydown", handleKeyDown);
      menuButtonRef.current?.focus();
    };
  }, [mobileOpen]);

  function changeTheme() {
    setLightTheme((current) => {
      document.documentElement.classList.toggle("theme-light", !current);
      return !current;
    });
  }

  async function signOut() {
    try {
      await logout();
      setSignOutError(null);
      navigate("/login", { replace: true });
    } catch (error) {
      setSignOutError(error instanceof Error ? error.message : "Sign-out could not be completed.");
    }
  }

  function searchAssets(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    navigate(`/assets?q=${encodeURIComponent(search.trim())}`);
    setMobileOpen(false);
  }

  const sideNavigation = (
    <nav aria-label="Primary navigation" className="primary-nav">
      <p className="nav-section-label">Workspace</p>
      {navigation.map(({ label, to, icon: Icon }) => (
        <NavLink
          end={to === "/"}
          key={to}
          to={to}
          onClick={() => setMobileOpen(false)}
          className={({ isActive }) => `nav-link${isActive ? " nav-link-active" : ""}`}
        >
          <Icon size={17} aria-hidden="true" />
          <span>{label}</span>
          <ChevronRight className="nav-chevron" size={14} aria-hidden="true" />
        </NavLink>
      ))}
      <div className="sidebar-bottom">
        <div className="sidebar-help"><CircleHelp size={17} /><span>Evidence only · no synthetic data</span></div>
        <p className="sidebar-version">Operations console · Stage 16</p>
      </div>
    </nav>
  );

  return (
    <div className="app-shell">
      <a className="skip-link" href="#main-content">Skip to content</a>
      <aside className="sidebar">
        <div className="brand-lockup">
          <div className="brand-symbol"><ChartNoAxesCombined size={20} aria-hidden="true" /></div>
          <div><strong>Asset governance</strong><span>OPERATIONS CONSOLE</span></div>
        </div>
        {sideNavigation}
      </aside>
      {mobileOpen ? (
        <div className="mobile-nav-backdrop" role="presentation" onClick={() => setMobileOpen(false)}>
          <div ref={mobilePanelRef} id="mobile-navigation" className="mobile-nav-panel" role="dialog" aria-modal="true" aria-label="Dashboard navigation" onClick={(event) => event.stopPropagation()}>
            <button ref={closeButtonRef} className="icon-button mobile-nav-close" aria-label="Close navigation" onClick={() => setMobileOpen(false)}>
              <X size={20} />
            </button>
            <div className="brand-lockup">
              <div className="brand-symbol"><ChartNoAxesCombined size={20} aria-hidden="true" /></div>
              <div><strong>Asset governance</strong><span>OPERATIONS CONSOLE</span></div>
            </div>
            {sideNavigation}
          </div>
        </div>
      ) : null}
      <div className="main-column">
        <header className="topbar">
          <button ref={menuButtonRef} className="icon-button mobile-menu-button" aria-label="Open navigation" aria-expanded={mobileOpen} aria-controls="mobile-navigation" onClick={() => setMobileOpen(true)}>
            <Menu size={20} />
          </button>
          <form className="global-search" role="search" onSubmit={searchAssets}>
            <Search size={16} aria-hidden="true" />
            <input
              aria-label="Search registered assets"
              placeholder="Search registered assets…"
              value={search}
              onChange={(event) => setSearch(event.target.value)}
            />
            <kbd>Enter</kbd>
          </form>
          <div className="topbar-actions">
            <span className="environment-indicator"><span className="live-dot" /> API-backed</span>
            <button className="icon-button" aria-label={lightTheme ? "Switch to dark theme" : "Switch to light theme"} onClick={changeTheme}>
              {lightTheme ? <Moon size={18} /> : <Sun size={18} />}
            </button>
            <div className="user-chip" title={`${session?.username ?? ""} · ${session?.role ?? ""}`}>
              <span className="avatar">{session?.username?.slice(0, 1).toUpperCase() || "?"}</span>
              <span className="user-chip-text"><strong>{session?.username}</strong><small>{session?.role}</small></span>
            </div>
            <button className="icon-button" aria-label="Sign out" onClick={() => void signOut()}>
              <LogOut size={18} />
            </button>
          </div>
        </header>
        <main id="main-content" className="page-content" tabIndex={-1}>
          {signOutError ? <div className="notice notice-danger" role="alert">{signOutError}</div> : null}
          <Outlet />
        </main>
      </div>
    </div>
  );
}
