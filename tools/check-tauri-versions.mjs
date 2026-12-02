#!/usr/bin/env node
// `tauri build` refuses to run when a Tauri crate and its npm package are not
// on the same major.minor. CI never runs `tauri build`, and Dependabot bumps
// crates and npm packages in separate PRs: each PR is green alone and merging
// one without the other breaks the release. This applies the same rule to the
// two committed lockfiles, so the gap fails CI instead.
//
// The rule is transcribed from tauri-cli v2.13.0:
// crates/tauri-cli/src/info/plugins.rs (which pairs, compared how),
// helpers/plugins.rs (the plugin list), helpers/cargo_manifest.rs (which crate
// version) and helpers/npm.rs (which npm packages).
import { readFileSync, realpathSync } from "node:fs";
import { dirname, join, posix } from "node:path";
import { fileURLToPath } from "node:url";

const RULE_SOURCE = "tauri-cli 2.13.0";

// The CLI compares `tauri` with `@tauri-apps/api`, then `tauri-plugin-<name>`
// with `@tauri-apps/plugin-<name>` for these names only.
export const KNOWN_PLUGINS = [
  "authenticator",
  "autostart",
  "barcode-scanner",
  "biometric",
  "cli",
  "clipboard-manager",
  "deep-link",
  "dialog",
  "fs",
  "geolocation",
  "global-shortcut",
  "haptics",
  "http",
  "localhost",
  "log",
  "nfc",
  "notification",
  "opener",
  "os",
  "persisted-scope",
  "positioner",
  "process",
  "shell",
  "single-instance",
  "sql",
  "store",
  "stronghold",
  "updater",
  "upload",
  "websocket",
  "window-state",
];

const normalize = (text) => text.replace(/\r\n/g, "\n");
const lines = (text) => normalize(text).split("\n");
const unquote = (value) => value.trim().replace(/^(['"])(.*)\1$/, "$2");

// A full `major.minor.patch` version, as Rust's semver::Version::parse accepts.
// Anything else (a requirement such as "2", a `link:` path) is not comparable
// and the CLI leaves that package out.
const SEMVER =
  /^(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)(?:-[0-9A-Za-z.-]+)?(?:\+[0-9A-Za-z.-]+)?$/;

function majorMinor(version) {
  const match = SEMVER.exec(version ?? "");
  return match ? { major: Number(match[1]), minor: Number(match[2]) } : undefined;
}

/** Every locked version of every crate: name → versions. */
export function parseCargoLock(text) {
  const versions = new Map();
  // The first chunk is the file header, whose `version = 4` is the format's.
  const blocks = normalize(text)
    .split(/^\[\[package\]\]$/m)
    .slice(1);
  for (const block of blocks) {
    const name = /^name = "([^"]+)"$/m.exec(block)?.[1];
    const version = /^version = "([^"]+)"$/m.exec(block)?.[1];
    if (name && version) {
      versions.set(name, [...(versions.get(name) ?? []), version]);
    }
  }
  return versions;
}

/**
 * What `pnpm list --depth 0` reports for the root project, which is what the
 * CLI reads: its dependencies and devDependencies, name → resolved version.
 */
export function parsePnpmLock(text) {
  const versions = new Map();
  let section;
  let importer;
  let group;
  let name;
  for (const line of lines(text)) {
    let match;
    if (/^\S/.test(line)) {
      section = line.replace(/:.*$/, "");
      importer = group = name = undefined;
    } else if (section !== "importers") {
      continue;
    } else if ((match = /^ {2}(\S.*):$/.exec(line))) {
      importer = unquote(match[1]);
      group = name = undefined;
    } else if ((match = /^ {4}(\S+):$/.exec(line))) {
      group = match[1];
      name = undefined;
    } else if ((match = /^ {6}(\S.*):$/.exec(line))) {
      name = unquote(match[1]);
    } else if (
      importer === "." &&
      (group === "dependencies" || group === "devDependencies") &&
      name !== undefined &&
      (match = /^ {8}version: (.+)$/.exec(line))
    ) {
      // `2.5.4(react@19.3.1)`: the suffix names the peers, not the version.
      versions.set(name, unquote(match[1]).replace(/\(.*$/, ""));
    }
  }
  return versions;
}

/** The lines of each table of a TOML document: table name → lines. */
function tomlTables(text) {
  const tables = new Map();
  let current = [];
  tables.set("", current);
  for (const line of lines(text)) {
    const header = /^\s*\[\[?([^\]]+)\]\]?\s*(?:#.*)?$/.exec(line);
    if (header) {
      const table = header[1].trim();
      current = tables.get(table) ?? [];
      tables.set(table, current);
    } else {
      current.push(line);
    }
  }
  return tables;
}

const tomlString = (text, key) =>
  new RegExp(`(?:^|[\\s{,])${key}\\s*=\\s*"([^"]*)"`, "m").exec(text)?.[1];

function versionAndPath(text) {
  const dependency = {};
  const version = tomlString(text, "version");
  const path = tomlString(text, "path");
  if (version !== undefined) dependency.version = version;
  if (path !== undefined) dependency.path = path;
  return dependency;
}

/**
 * The `[dependencies]` table of a Cargo.toml: name → { version?, path? }.
 * Only that table, as in the CLI: not build, dev or target-specific ones.
 */
export function parseCargoManifestDependencies(text) {
  const dependencies = new Map();
  const tables = tomlTables(text);

  const entries = tables.get("dependencies") ?? [];
  for (let index = 0; index < entries.length; index += 1) {
    const dotted = /^\s*"?([A-Za-z0-9_-]+)"?\.(version|path)\s*=\s*"([^"]*)"/.exec(entries[index]);
    if (dotted) {
      const [, name, key, value] = dotted;
      dependencies.set(name, { ...dependencies.get(name), [key]: value });
      continue;
    }
    const entry = /^\s*"?([A-Za-z0-9_-]+)"?\s*=\s*(.*)$/.exec(entries[index]);
    if (!entry) continue;
    const [, name, first] = entry;
    if (first.startsWith('"')) {
      dependencies.set(name, { version: /^"([^"]*)"/.exec(first)?.[1] ?? "" });
    } else if (first.startsWith("{")) {
      // An inline table runs over several lines when it holds an array.
      let value = first;
      while (!value.includes("}") && index + 1 < entries.length) {
        index += 1;
        value += `\n${entries[index]}`;
      }
      dependencies.set(name, versionAndPath(value));
    }
  }

  for (const [table, body] of tables) {
    const name = /^dependencies\.(.+)$/.exec(table)?.[1];
    if (name !== undefined) {
      dependencies.set(unquote(name), versionAndPath(body.join("\n")));
    }
  }
  return dependencies;
}

/**
 * The version the CLI keeps for a crate: the locked one when Cargo.lock holds
 * exactly one, otherwise what Cargo.toml declares (possibly through a path).
 */
function crateVersion(name, locked, manifestDependencies, readFile) {
  const versions = locked.get(name) ?? [];
  if (versions.length === 1) return versions[0];
  const dependency = manifestDependencies.get(name);
  if (dependency?.version !== undefined) return dependency.version;
  if (dependency?.path !== undefined) {
    const manifest = readFile(posix.join(dependency.path, "Cargo.toml"));
    const packageTable = manifest === undefined ? undefined : tomlTables(manifest).get("package");
    return packageTable && tomlString(packageTable.join("\n"), "version");
  }
  return undefined;
}

export const formatPair = ({ crateName, crateVersion: crate, npmName, npmVersion }) =>
  `${crateName} (v${crate}) : ${npmName} (v${npmVersion})`;

/**
 * `readFile` resolves a path relative to the Tauri directory and returns the
 * file's text, or undefined when it does not exist.
 */
export function checkTauriVersions({
  cargoLock,
  pnpmLock,
  cargoManifest = "",
  readFile = () => undefined,
}) {
  const locked = parseCargoLock(cargoLock);
  const manifestDependencies = parseCargoManifestDependencies(cargoManifest);
  const npmVersions = parsePnpmLock(pnpmLock);

  // A pair exists only when both sides have a comparable version: a plugin
  // installed on one side only is not the CLI's business, nor this script's.
  const pair = (crateName, npmName) => {
    const crate = crateVersion(crateName, locked, manifestDependencies, readFile);
    const npmVersion = npmVersions.get(npmName);
    const left = majorMinor(crate);
    const right = majorMinor(npmVersion);
    if (!left || !right) return undefined;
    const matches = left.major === right.major && left.minor === right.minor;
    return { crateName, crateVersion: crate, npmName, npmVersion, matches };
  };
  const pluginPair = (plugin) => pair(`tauri-plugin-${plugin}`, `@tauri-apps/plugin-${plugin}`);
  const present = (candidate) => candidate !== undefined;

  const compared = [pair("tauri", "@tauri-apps/api"), ...KNOWN_PLUGINS.map(pluginPair)].filter(
    present,
  );

  // The CLI passes when it finds nothing to compare. A gate that does the same
  // would stay green the day one of the two file formats changes.
  if (compared.length === 0) {
    throw new Error(
      "no Tauri crate/npm pair found in src-tauri/Cargo.lock and pnpm-lock.yaml: nothing was checked",
    );
  }

  const uncompared = [...npmVersions.keys()]
    .map((npmName) => /^@tauri-apps\/plugin-(.+)$/.exec(npmName)?.[1])
    .filter((plugin) => plugin !== undefined && !KNOWN_PLUGINS.includes(plugin))
    .sort()
    .map(pluginPair)
    .filter(present);

  return { compared, mismatched: compared.filter((p) => !p.matches), uncompared };
}

function main() {
  const root = join(dirname(fileURLToPath(import.meta.url)), "..");
  const tauriDir = join(root, "src-tauri");
  const readOptional = (path) => {
    try {
      return readFileSync(path, "utf8");
    } catch (error) {
      if (error.code === "ENOENT") return undefined;
      throw error;
    }
  };
  const indent = (pairs) => pairs.map((p) => `  ${formatPair(p)}`).join("\n");

  let result;
  try {
    result = checkTauriVersions({
      cargoLock: readFileSync(join(tauriDir, "Cargo.lock"), "utf8"),
      pnpmLock: readFileSync(join(root, "pnpm-lock.yaml"), "utf8"),
      cargoManifest: readOptional(join(tauriDir, "Cargo.toml")),
      readFile: (relative) => readOptional(join(tauriDir, relative)),
    });
  } catch (error) {
    console.error(`check-tauri-versions: ${error.message}`);
    process.exit(1);
  }

  if (result.uncompared.length > 0) {
    console.log(`Not compared, plugins unknown to ${RULE_SOURCE}:\n${indent(result.uncompared)}`);
  }
  if (result.mismatched.length > 0) {
    console.error(
      "Found version mismatched Tauri packages. `tauri build` refuses them: the npm package " +
        `and the Rust crate must be on the same major.minor.\n${indent(result.mismatched)}\n` +
        "Bump both sides together: src-tauri/Cargo.lock and pnpm-lock.yaml.",
    );
    process.exit(1);
  }
  console.log(
    `Tauri crates and npm packages are on the same major.minor (rule of ${RULE_SOURCE}):\n` +
      indent(result.compared),
  );
}

// The tests import this module: only a direct run reads the repository.
if (process.argv[1] && realpathSync(process.argv[1]) === fileURLToPath(import.meta.url)) {
  main();
}
