import { useEffect, useRef, useState, type JSX } from "react";
import { invoke } from "@tauri-apps/api/core";
import type {
  LoadedProfile,
  ProbeResult,
  ProfileMetadata,
  ProxySaslArgs,
  ProxyStatus,
  ProxyTlsArgs,
  SaslMechanism,
  SaveProfileArgs,
  TestUpstreamResult,
} from "../types";

const DEFAULT_LISTEN_PORT = 9092;
/** localStorage key for the last profile that successfully started a proxy. */
const LAST_PROFILE_KEY = "kapture.lastProfile";

interface Initial {
  upstream: string;
}

interface Props {
  defaultUpstream: string;
  initial?: Partial<Initial> | undefined;
  isEditing: boolean;
  /**
   * Called when the user starts the proxy listener. The parent stores the
   * resulting `ProxyStatus` so the cluster pill can show
   * `proxy {listenAddr} → {upstream}`.
   */
  onProxyStarted: (status: ProxyStatus) => void;
  /** Surfaces a proxy start failure to the parent's `error` slot. */
  onProxyError: (message: string) => void;
  /** Optimistic flip to "connecting" while the proxy listener boots. */
  onProxyStarting: () => void;
  onCancel?: (() => void) | undefined;
  pending: boolean;
  error: string | null;
}

/**
 * Connection dialog — proxy-only.
 *
 * Client (rdkafka) mode was removed. The dialog binds a proxy listener
 * on `127.0.0.1:listenPort`, optionally with upstream TLS / SASL.
 * Profiles still apply: a saved profile's `bootstrapServers` field
 * pre-fills the upstream broker. Per-profile SASL credentials are
 * NOT auto-applied to the proxy form — proxy mode lets the user
 * configure upstream auth explicitly per session.
 */
export function ConnectionDialog({
  defaultUpstream,
  initial,
  isEditing,
  onProxyStarted,
  onProxyError,
  onProxyStarting,
  onCancel,
  pending,
  error,
}: Props): JSX.Element {
  const [upstream, setUpstream] = useState(initial?.upstream ?? defaultUpstream);
  const [listenPort, setListenPort] = useState(DEFAULT_LISTEN_PORT);
  // Upstream TLS. Defence in depth: secrets never round-trip through
  // localStorage / profiles, so these always start blank on edit.
  const [useTls, setUseTls] = useState(false);
  const [tlsCaPath, setTlsCaPath] = useState("");
  const [tlsSkipHostname, setTlsSkipHostname] = useState(false);
  // Upstream SASL. Backend supports PLAIN + SCRAM-SHA-{256,512}.
  const [useSasl, setUseSasl] = useState(false);
  const [saslMechanism, setSaslMechanism] = useState<SaslMechanism>("PLAIN");
  const [saslUsername, setSaslUsername] = useState("");
  const [saslPassword, setSaslPassword] = useState("");
  const [validationError, setValidationError] = useState<string | null>(null);
  // True when the loaded profile has a SASL password in `secrets.json`
  // but we deliberately don't paste it back into the form — surfaces a
  // "re-enter password" hint so the user knows why it's blank.
  const [savedSaslPasswordHint, setSavedSaslPasswordHint] = useState(false);
  // SNI for upstream TLS. Empty = derive from upstream host. Persisted
  // as-is in profiles so a load round-trips.
  const [tlsServerName, setTlsServerName] = useState("");
  // Optional Confluent Schema Registry URL. Empty = no resolver.
  // Persisted on the profile so a load round-trips.
  const [registryUrl, setRegistryUrl] = useState("");

  // "Test" button state. Result is shown inline below the actions row;
  // auto-clears 5 s after success or when any form field changes (so a
  // stale OK never tricks the user into trusting a broken config).
  const [testing, setTesting] = useState(false);
  const [testResult, setTestResult] = useState<TestUpstreamResult | null>(null);
  const testClearTimerRef = useRef<number | null>(null);

  const [profiles, setProfiles] = useState<ProfileMetadata[]>([]);
  const [selectedProfile, setSelectedProfile] = useState<string>("");
  const [profileError, setProfileError] = useState<string | null>(null);
  const [profileBusy, setProfileBusy] = useState(false);
  // Inline "save profile" name-entry row. `null` = row hidden; a string
  // (even empty) = row visible. Replaces `window.prompt`, which Tauri 2's
  // webview disables silently — clicking "Save profile…" did nothing.
  const [profileNameInput, setProfileNameInput] = useState<string | null>(null);
  const [savingProfile, setSavingProfile] = useState(false);

  // Auto-detect: probe localhost on mount only when the user is starting
  // from the blank state. We don't overwrite any field the user has
  // already typed. Fires once.
  const detectedRef = useRef(false);
  useEffect(() => {
    if (detectedRef.current || isEditing || initial !== undefined) {
      return;
    }
    detectedRef.current = true;
    void (async () => {
      try {
        const probe = await invoke<ProbeResult>("probe_localhost_brokers");
        if (probe.bootstrapServers !== null) {
          setUpstream((current) =>
            current.trim() === defaultUpstream || current.trim() === ""
              ? (probe.bootstrapServers ?? current)
              : current,
          );
        }
      } catch (err) {
        // Probe is best-effort; never surface to the user.
        console.warn("probe_localhost failed", err);
      }
    })();
    // Run-once-on-mount: the deps are intentionally only read, not tracked.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);

  useEffect(() => {
    // First mount: load profiles, then auto-apply the one used the last
    // time the user started a proxy. Skip when editing or when the
    // parent passed an explicit `initial` — both cases mean the form
    // already has a meaningful state and a profile load would clobber
    // user intent.
    void (async () => {
      await refreshProfiles();
      if (isEditing || initial !== undefined) {
        return;
      }
      let lastName: string | null = null;
      try {
        lastName = window.localStorage.getItem(LAST_PROFILE_KEY);
      } catch {
        /* ignore */
      }
      if (lastName !== null && lastName !== "") {
        // Only apply if the profile still exists — it may have been
        // deleted since the last session. Safe to read profiles via
        // backend rather than the in-flight `profiles` state, which
        // hasn't propagated through React yet.
        try {
          const list = await invoke<ProfileMetadata[]>("list_profiles");
          if (list.some((p) => p.name === lastName)) {
            await applyProfile(lastName);
          }
        } catch (err) {
          console.warn("auto-apply last profile failed", err);
        }
      }
    })();
    // Run-once-on-mount; deps are intentionally read-only.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);

  // Clear any pending auto-dismiss timer on unmount so a state-update
  // doesn't fire on a torn-down component.
  useEffect(() => {
    return () => {
      if (testClearTimerRef.current !== null) {
        window.clearTimeout(testClearTimerRef.current);
      }
    };
  }, []);

  // Esc closes the dialog when a cancel handler is wired in. We skip
  // when the inline "save profile" name input is open — Esc there
  // should just dismiss that row, not the whole dialog. Same for the
  // SnippetsModal / McpModal pattern.
  useEffect(() => {
    if (!onCancel) {
      return;
    }
    const onKey = (e: KeyboardEvent): void => {
      if (e.key !== "Escape") {
        return;
      }
      if (profileNameInput !== null) {
        setProfileNameInput(null);
        return;
      }
      onCancel();
    };
    window.addEventListener("keydown", onKey);
    return () => {
      window.removeEventListener("keydown", onKey);
    };
  }, [onCancel, profileNameInput]);

  /**
   * Drop the inline Test result. Called from every form-field setter
   * so a stale "OK" doesn't bleed across config changes the user just
   * made — the spec calls this out explicitly.
   */
  function clearTestResult(): void {
    if (testResult !== null) {
      setTestResult(null);
    }
    if (testClearTimerRef.current !== null) {
      window.clearTimeout(testClearTimerRef.current);
      testClearTimerRef.current = null;
    }
  }

  async function runTest(): Promise<void> {
    if (testClearTimerRef.current !== null) {
      window.clearTimeout(testClearTimerRef.current);
      testClearTimerRef.current = null;
    }
    if (useSasl && (saslUsername.trim() === "" || saslPassword === "")) {
      setTestResult({
        ok: false,
        latencyMs: 0,
        message: "Upstream SASL requires both username and password.",
        apiVersionsCount: null,
      });
      return;
    }
    const upstreamTls: ProxyTlsArgs | null = useTls
      ? {
          serverName: tlsServerName,
          caPath: tlsCaPath.trim() === "" ? null : tlsCaPath.trim(),
          skipHostnameVerification: tlsSkipHostname,
        }
      : null;
    const upstreamSasl: ProxySaslArgs | null = useSasl
      ? {
          mechanism: saslMechanism,
          username: saslUsername,
          password: saslPassword,
        }
      : null;
    setTesting(true);
    setTestResult(null);
    try {
      const result = await invoke<TestUpstreamResult>("test_proxy_upstream", {
        upstream: upstream.trim(),
        upstreamTls,
        upstreamSasl,
      });
      setTestResult(result);
      if (result.ok) {
        // Auto-clear OK results after 5s — the spec mirrors curl /
        // postman one-shot probe UX. Failures stay until the user
        // edits the form.
        testClearTimerRef.current = window.setTimeout(() => {
          setTestResult(null);
          testClearTimerRef.current = null;
        }, 5000);
      }
    } catch (err) {
      const message = err instanceof Error ? err.message : String(err);
      setTestResult({ ok: false, latencyMs: 0, message, apiVersionsCount: null });
    } finally {
      setTesting(false);
    }
  }

  async function refreshProfiles(): Promise<void> {
    try {
      const list = await invoke<ProfileMetadata[]>("list_profiles");
      setProfiles(list);
    } catch (err) {
      console.error("list_profiles failed", err);
    }
  }

  async function applyProfile(name: string): Promise<void> {
    setSelectedProfile(name);
    if (name === "") {
      return;
    }
    setProfileBusy(true);
    setProfileError(null);
    try {
      const profile = await invoke<LoadedProfile>("load_profile", { name });
      setUpstream(profile.bootstrapServers);
      setRegistryUrl(profile.schemaRegistryUrl ?? "");
      // Restore proxy-mode TLS state. Toggle reflects "has saved
      // upstreamTls"; field values are zeroed when the profile didn't
      // record TLS so a stale prior selection doesn't bleed in.
      if (profile.upstreamTls !== null) {
        setUseTls(true);
        setTlsServerName(profile.upstreamTls.serverName);
        const caPath = profile.upstreamTls.caPath ?? "";
        setTlsCaPath(caPath);
        // The name waiver exists only with a CA file (the backend
        // refuses it otherwise); a profile saved before that rule
        // loads with the box off rather than in a state Start rejects.
        setTlsSkipHostname(profile.upstreamTls.skipHostnameVerification && caPath.trim() !== "");
      } else {
        setUseTls(false);
        setTlsServerName("");
        setTlsCaPath("");
        setTlsSkipHostname(false);
      }
      // Restore proxy-mode SASL state. The backend resolves the
      // upstream SASL password from `secrets.json` at load time
      // (`<name>::proxy-sasl`); when present we paste it back into
      // the form so a profile load is one click away from a working
      // proxy. Earlier behaviour left the field blank ("defence in
      // depth") which was painful in practice — the secret already
      // round-trips through that file on every save, so reading it
      // back doesn't broaden the threat surface.
      // The "re-enter" hint only surfaces in the broken case where
      // `hasPassword === true` but `secrets.json` held nothing
      // (entry removed out-of-band, file lost or unreadable).
      if (profile.upstreamSasl !== null) {
        setUseSasl(true);
        setSaslMechanism(profile.upstreamSasl.mechanism);
        setSaslUsername(profile.upstreamSasl.username);
        const resolved = profile.upstreamSaslPassword ?? "";
        setSaslPassword(resolved);
        setSavedSaslPasswordHint(profile.upstreamSasl.hasPassword && resolved === "");
      } else {
        setUseSasl(false);
        setSaslMechanism("PLAIN");
        setSaslUsername("");
        setSaslPassword("");
        setSavedSaslPasswordHint(false);
      }
    } catch (err) {
      const message = err instanceof Error ? err.message : String(err);
      setProfileError(message);
    } finally {
      setProfileBusy(false);
    }
  }

  function openSaveProfileRow(): void {
    // Default to the current profile name if editing one, otherwise to
    // the upstream string — matches the previous prompt's default.
    setProfileNameInput(selectedProfile || upstream);
    setProfileError(null);
  }

  function cancelSaveProfile(): void {
    setProfileNameInput(null);
  }

  async function confirmSaveProfile(): Promise<void> {
    const name = (profileNameInput ?? "").trim();
    if (name === "") {
      return;
    }
    // Snapshot the proxy-mode TLS / SASL form state into the profile.
    // The password lives in `secrets.json`: pass it along when the user
    // typed one, otherwise `null` (= leave any existing entry alone).
    // Empty string would *clear* the entry — we don't want that on a
    // round-trip save where the form simply hasn't been filled in.
    const upstreamTls = useTls
      ? {
          serverName: tlsServerName,
          caPath: tlsCaPath.trim() === "" ? null : tlsCaPath.trim(),
          skipHostnameVerification: tlsSkipHostname,
        }
      : null;
    const upstreamSasl = useSasl
      ? {
          mechanism: saslMechanism,
          username: saslUsername,
          password: saslPassword === "" ? null : saslPassword,
        }
      : null;
    const args: SaveProfileArgs = {
      name,
      bootstrapServers: upstream.trim(),
      topicPattern: null,
      schemaRegistryUrl: registryUrl.trim() === "" ? null : registryUrl.trim(),
      auth: null,
      fromBeginning: false,
      upstreamTls,
      upstreamSasl,
    };
    setSavingProfile(true);
    setProfileError(null);
    try {
      await invoke("save_profile", { args });
      await refreshProfiles();
      setSelectedProfile(name);
      setProfileNameInput(null);
    } catch (err) {
      setProfileError(err instanceof Error ? err.message : String(err));
    } finally {
      setSavingProfile(false);
    }
  }

  async function deleteSelectedProfile(): Promise<void> {
    if (selectedProfile === "") {
      return;
    }
    if (!window.confirm(`Delete profile "${selectedProfile}"?`)) {
      return;
    }
    setProfileBusy(true);
    setProfileError(null);
    try {
      await invoke("delete_profile", { name: selectedProfile });
      setSelectedProfile("");
      await refreshProfiles();
    } catch (err) {
      setProfileError(err instanceof Error ? err.message : String(err));
    } finally {
      setProfileBusy(false);
    }
  }

  const submit = (): void => {
    const trimmedUpstream = upstream.trim();
    if (useSasl && (saslUsername.trim() === "" || saslPassword === "")) {
      setValidationError("Upstream SASL requires both username and password.");
      return;
    }
    setValidationError(null);
    const upstreamTls: ProxyTlsArgs | null = useTls
      ? {
          // Empty string lets the backend derive SNI from the bootstrap host.
          serverName: tlsServerName,
          caPath: tlsCaPath.trim() === "" ? null : tlsCaPath.trim(),
          skipHostnameVerification: tlsSkipHostname,
        }
      : null;
    const upstreamSasl: ProxySaslArgs | null = useSasl
      ? {
          mechanism: saslMechanism,
          username: saslUsername,
          password: saslPassword,
        }
      : null;
    onProxyStarting();
    void (async () => {
      try {
        const status = await invoke<ProxyStatus>("start_proxy", {
          upstream: trimmedUpstream,
          listenPort,
          upstreamTls,
          upstreamSasl,
          schemaRegistryUrl: registryUrl.trim() === "" ? null : registryUrl.trim(),
        });
        // Auto-save edits back to the loaded profile. If the user
        // started from an existing profile, any tweak they made
        // (upstream, TLS toggle, SASL creds) is rolled into a save
        // on Start — no separate "Save profile" click needed. The
        // "Save profile…" button is only surfaced when starting
        // ad-hoc (no profile loaded) so the user can name it.
        if (selectedProfile !== "") {
          const saveTls = useTls
            ? {
                serverName: tlsServerName,
                caPath: tlsCaPath.trim() === "" ? null : tlsCaPath.trim(),
                skipHostnameVerification: tlsSkipHostname,
              }
            : null;
          const saveSasl = useSasl
            ? {
                mechanism: saslMechanism,
                username: saslUsername,
                password: saslPassword === "" ? null : saslPassword,
              }
            : null;
          const args: SaveProfileArgs = {
            name: selectedProfile,
            bootstrapServers: trimmedUpstream,
            topicPattern: null,
            schemaRegistryUrl: registryUrl.trim() === "" ? null : registryUrl.trim(),
            auth: null,
            fromBeginning: false,
            upstreamTls: saveTls,
            upstreamSasl: saveSasl,
          };
          try {
            await invoke("save_profile", { args });
          } catch (err) {
            // Silent: the proxy is already up. Surface a console
            // hint so a power user can see why their tweak didn't
            // round-trip — but don't block the connection flow.
            console.warn("auto-save profile failed", err);
          }
        }
        try {
          // Remember the profile (or empty string when ad-hoc) so the
          // next session opens the dialog pre-filled with what worked
          // last time. Empty value clears any prior remembrance — the
          // user explicitly started without a profile.
          window.localStorage.setItem(LAST_PROFILE_KEY, selectedProfile);
        } catch {
          /* localStorage may be unavailable — best-effort */
        }
        onProxyStarted(status);
      } catch (err) {
        const message = err instanceof Error ? err.message : String(err);
        onProxyError(message);
      }
    })();
  };

  return (
    <div className="dialog-backdrop">
      <form
        className="dialog"
        onSubmit={(event) => {
          event.preventDefault();
          submit();
        }}
      >
        <div className="dialog__header">
          <h2 className="dialog__title">{isEditing ? "Edit proxy" : "Start proxy"}</h2>
          {onCancel ? (
            <button
              type="button"
              className="modal__close"
              onClick={onCancel}
              aria-label="Close dialog"
              title="Close"
            >
              ×
            </button>
          ) : null}
        </div>
        <div className="dialog__profile-row">
          <select
            className="dialog__input"
            value={selectedProfile}
            onChange={(e) => {
              void applyProfile(e.target.value);
            }}
            disabled={profileBusy}
          >
            <option value="">— New proxy —</option>
            {profiles.map((p) => (
              <option key={p.name} value={p.name}>
                {p.name} ({p.bootstrapServers})
              </option>
            ))}
          </select>
          <button
            type="button"
            className="btn"
            onClick={() => {
              void deleteSelectedProfile();
            }}
            disabled={profileBusy || selectedProfile === ""}
            title="Delete this profile"
          >
            Delete
          </button>
        </div>
        {profileError !== null ? <p className="dialog__error">{profileError}</p> : null}
        <div className="dialog__section">
          <div className="dialog__section-title">Bootstrap</div>
          <label className="dialog__field">
            <span className="dialog__label">Bootstrap servers</span>
            <input
              className="dialog__input"
              value={upstream}
              onChange={(e) => {
                setUpstream(e.target.value);
                clearTestResult();
              }}
              placeholder="kafka.example.com:9092"
              spellCheck={false}
              autoComplete="off"
              required
            />
          </label>
          <label className="dialog__check">
            <input
              type="checkbox"
              checked={useTls}
              onChange={(e) => {
                setUseTls(e.target.checked);
                clearTestResult();
              }}
            />
            <span>Bootstrap server uses TLS</span>
          </label>
          {useTls ? (
            <>
              <label className="dialog__field">
                <span className="dialog__label">
                  CA certificate path (optional)
                  <span className="dialog__hint-inline">empty = built-in public CAs</span>
                </span>
                <input
                  className="dialog__input"
                  value={tlsCaPath}
                  onChange={(e) => {
                    setTlsCaPath(e.target.value);
                    if (e.target.value.trim() === "") {
                      setTlsSkipHostname(false);
                    }
                    clearTestResult();
                  }}
                  placeholder="/path/to/ca.pem"
                  spellCheck={false}
                  autoComplete="off"
                />
                <span className="dialog__hint">
                  A PEM file: the CA that signed the broker&apos;s certificate, or for a self-signed
                  broker that certificate itself.
                </span>
              </label>
              <div className="dialog__field">
                <label className="dialog__check">
                  <input
                    type="checkbox"
                    checked={tlsSkipHostname}
                    disabled={tlsCaPath.trim() === ""}
                    onChange={(e) => {
                      setTlsSkipHostname(e.target.checked);
                      clearTestResult();
                    }}
                    aria-describedby="tls-skip-hostname-hint"
                  />
                  <span>Skip hostname verification</span>
                </label>
                <span className="dialog__hint" id="tls-skip-hostname-hint">
                  Needs a CA certificate path: against the public CAs, any certificate issued to
                  anyone would pass. With one, accepts a certificate from that file issued for
                  another host name (IP address, port-forward).
                </span>
              </div>
            </>
          ) : null}
          <label className="dialog__check">
            <input
              type="checkbox"
              checked={useSasl}
              onChange={(e) => {
                setUseSasl(e.target.checked);
                clearTestResult();
              }}
            />
            <span>Bootstrap server requires SASL</span>
          </label>
          {useSasl ? (
            <>
              <label className="dialog__field">
                <span className="dialog__label">Mechanism</span>
                <select
                  className="dialog__input"
                  value={saslMechanism}
                  onChange={(e) => {
                    setSaslMechanism(e.target.value as SaslMechanism);
                    clearTestResult();
                  }}
                >
                  <option value="PLAIN">SASL/PLAIN</option>
                  <option value="SCRAM-SHA-256">SASL/SCRAM-SHA-256</option>
                  <option value="SCRAM-SHA-512">SASL/SCRAM-SHA-512</option>
                </select>
              </label>
              <label className="dialog__field">
                <span className="dialog__label">Username</span>
                <input
                  className="dialog__input"
                  value={saslUsername}
                  onChange={(e) => {
                    setSaslUsername(e.target.value);
                    clearTestResult();
                  }}
                  spellCheck={false}
                  autoComplete="off"
                  required
                />
              </label>
              <label className="dialog__field">
                <span className="dialog__label">
                  Password
                  {savedSaslPasswordHint && saslPassword === "" ? (
                    <span className="dialog__hint-inline">not stored in profile — re-enter</span>
                  ) : null}
                </span>
                <input
                  type="password"
                  className="dialog__input"
                  value={saslPassword}
                  onChange={(e) => {
                    setSaslPassword(e.target.value);
                    if (savedSaslPasswordHint) {
                      setSavedSaslPasswordHint(false);
                    }
                    clearTestResult();
                  }}
                  autoComplete="off"
                  required
                />
              </label>
            </>
          ) : null}
        </div>
        <details
          className="dialog__section dialog__section--collapsible"
          // Auto-expand when the loaded profile already carries an
          // SR URL — otherwise users would never see the value
          // they configured.
          open={registryUrl !== ""}
        >
          <summary className="dialog__section-title">Schema Registry (optional)</summary>
          <label className="dialog__field">
            <span className="dialog__label">URL</span>
            <input
              className="dialog__input"
              type="text"
              value={registryUrl}
              onChange={(e) => {
                setRegistryUrl(e.target.value);
                clearTestResult();
              }}
              placeholder="http://localhost:18081"
              spellCheck={false}
              autoComplete="off"
            />
            <span className="dialog__hint">
              Confluent-style HTTP(S) endpoint. Leave empty to skip schema name resolution; messages
              will still surface their schema id.
            </span>
          </label>
        </details>
        <div className="dialog__section">
          <div className="dialog__section-title">Local</div>
          <label className="dialog__field">
            <span className="dialog__label">Listen port (127.0.0.1)</span>
            <input
              className="dialog__input"
              type="number"
              value={listenPort}
              onChange={(e) => {
                setListenPort(Number(e.target.value));
                clearTestResult();
              }}
              min={1}
              max={65535}
              required
            />
            <span className="dialog__hint">
              Bound to 127.0.0.1 — only reachable from this machine.
            </span>
          </label>
        </div>
        {validationError !== null ? <p className="dialog__error">{validationError}</p> : null}
        {error !== null ? <p className="dialog__error">{error}</p> : null}
        <div className="dialog__actions">
          {selectedProfile === "" ? (
            // Only surfaced when starting from scratch (no profile
            // loaded). When an existing profile is loaded, edits are
            // auto-saved on Start — see the `submit()` handler.
            <button
              type="button"
              className="btn"
              onClick={openSaveProfileRow}
              disabled={profileBusy || savingProfile || profileNameInput !== null}
            >
              Save profile…
            </button>
          ) : null}
          <button
            type="button"
            className="btn"
            onClick={() => {
              void runTest();
            }}
            disabled={testing || pending || upstream.trim() === ""}
            title="Connect, run handshake (TLS/SASL), exchange ApiVersions, then close. Doesn't start the proxy."
          >
            {testing ? "Testing…" : "Test"}
          </button>
          <button type="submit" className="btn btn--primary" disabled={pending}>
            {pending ? "Starting…" : isEditing ? "Restart proxy" : "Start proxy"}
          </button>
        </div>
        {testResult !== null ? (
          <p
            className={
              testResult.ok ? "dialog__test-result dialog__test-result--ok" : "dialog__error"
            }
          >
            {testResult.ok ? "✓ OK" : `✗ ${testResult.message}`}
          </p>
        ) : null}
        {profileNameInput !== null ? (
          <div className="dialog__profile-row">
            <input
              className="dialog__input"
              value={profileNameInput}
              onChange={(e) => {
                setProfileNameInput(e.target.value);
              }}
              onKeyDown={(e) => {
                if (e.key === "Enter") {
                  e.preventDefault();
                  void confirmSaveProfile();
                } else if (e.key === "Escape") {
                  e.preventDefault();
                  cancelSaveProfile();
                }
              }}
              placeholder="Profile name"
              spellCheck={false}
              autoComplete="off"
              autoFocus
              disabled={savingProfile}
            />
            <button
              type="button"
              className="btn btn--primary"
              onClick={() => {
                void confirmSaveProfile();
              }}
              disabled={savingProfile || profileNameInput.trim() === ""}
            >
              {savingProfile ? "Saving…" : "Save"}
            </button>
            <button
              type="button"
              className="btn"
              onClick={cancelSaveProfile}
              disabled={savingProfile}
            >
              Cancel
            </button>
          </div>
        ) : null}
      </form>
    </div>
  );
}
