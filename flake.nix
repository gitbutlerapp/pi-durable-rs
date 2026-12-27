{
  description = "Development shell for pi-durable-rs";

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
      # are for checking that the crates compile on Linux, Windows and iOS, with the commands in README.md.
      toolchain = pkgs.rust-bin.stable.latest.default.override {
        extensions = [
          "rust-src"
          "rust-analyzer"
        ];
        targets = [
          "x86_64-unknown-linux-gnu"
          "aarch64-unknown-linux-gnu"
          "x86_64-pc-windows-gnu"
          "aarch64-apple-ios"
          "aarch64-apple-ios-sim"
        ];
      };
    in
    {
      devShells.aarch64-darwin.default = pkgs.mkShell {
        packages = [
          toolchain
          pkgs.git
          # A C compiler for the Linux and Windows targets, for the crates with C code (SQLite, zstd, aws-lc, psm).
          pkgs.cargo-zigbuild
          pkgs.zig
        ];
        RUST_SRC_PATH = "${toolchain}/lib/rustlib/src/rust/library";
      };
    };
}
