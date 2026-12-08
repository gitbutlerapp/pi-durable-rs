{
  description = "Development shell for pi-durable-rust";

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
      # flake.lock fixes which stable release this is; clippy and rustfmt are in the default profile. The extra targets
      # are for `cargo-zigbuild check --target <target>`, which checks that the crates compile on Linux and Windows.
      toolchain = pkgs.rust-bin.stable.latest.default.override {
        extensions = [
          "rust-src"
          "rust-analyzer"
        ];
        targets = [
          "x86_64-unknown-linux-gnu"
          "aarch64-unknown-linux-gnu"
          "x86_64-pc-windows-gnu"
        ];
      };
    in
    {
      devShells.aarch64-darwin.default = pkgs.mkShell {
        packages = [
          toolchain
          pkgs.git
          # A C compiler for each extra target, for the crates with C code (SQLite, zstd, aws-lc, psm).
          pkgs.cargo-zigbuild
          pkgs.zig
        ];
        RUST_SRC_PATH = "${toolchain}/lib/rustlib/src/rust/library";
      };
    };
}
