{
  description = "Development shell for pi-durable-rust, the Rust port of pi-durable";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixpkgs-unstable";
    rust-overlay = {
      url = "github:oxalica/rust-overlay";
      inputs.nixpkgs.follows = "nixpkgs";
    };
  };

  outputs =
    { nixpkgs, rust-overlay, ... }:
    let
      pkgs = import nixpkgs {
        system = "aarch64-darwin";
        overlays = [ (import rust-overlay) ];
      };
      # flake.lock fixes which stable release this is; clippy and rustfmt are in the default profile.
      toolchain = pkgs.rust-bin.stable.latest.default.override {
        extensions = [
          "rust-src"
          "rust-analyzer"
        ];
      };
    in
    {
      devShells.aarch64-darwin.default = pkgs.mkShell {
        packages = [
          toolchain
          # Tests that run real programs spawn `node`: crates/pi-durable/tests/upstream/env_node.rs and the MCP
          # servers of crates/pi-mcp/tests/upstream/{pipe,stdio}.rs. scripts/loop.js runs on it too.
          pkgs.nodejs_24
          # tomllib and the scripts in scripts/.
          pkgs.python3
          # crates/pi-durable/tests/compat/fixture_dbs.rs reads the fixture databases with `sqlite3`.
          pkgs.sqlite
          pkgs.git
          # fixtures/images/generate.py: ImageMagick 7.1.2-36 (`magick`), libjpeg-turbo 3.2.1 (`cjpeg`) and libwebp 1.6.0
          # (`cwebp`, `webpmux`), the versions that made the checked-in fixtures.
          pkgs.imagemagick
          pkgs.libjpeg_turbo
          pkgs.libwebp
        ];
        RUST_SRC_PATH = "${toolchain}/lib/rustlib/src/rust/library";
      };
    };
}
