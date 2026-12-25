import { spawnSync } from "node:child_process";
import { createRequire } from "node:module";
import { delimiter, dirname, resolve } from "node:path";

const requireFromPreset = createRequire(
  import.meta.resolve("@iimmpact-sdn-bhd/oxlint/package.json"),
);
const oxlintPackage = requireFromPreset.resolve("oxlint/package.json");
const tsgolintPackage = requireFromPreset.resolve(
  "oxlint-tsgolint/package.json",
);
const executable = resolve(dirname(oxlintPackage), "bin/oxlint");
const dependencyBin = resolve(dirname(tsgolintPackage), "../.bin");

const result = spawnSync(
  process.execPath,
  [
    executable,
    "--config",
    resolve("oxlint.config.ts"),
    "--tsconfig",
    "tsconfig.json",
    "--deny-warnings",
    "--report-unused-disable-directives",
    "src",
    "test",
    "scripts",
    "oxlint.config.ts",
  ],
  {
    env: {
      ...process.env,
      PATH: `${dependencyBin}${delimiter}${process.env["PATH"] ?? ""}`,
    },
    stdio: "inherit",
  },
);
if (result.error) throw result.error;
process.exit(result.status ?? 1);
