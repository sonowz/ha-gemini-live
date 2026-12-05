{
  description = "Gemini Live WebSocket custom component for Home Assistant";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";
  };

  outputs = { self, nixpkgs }:
    let
      supportedSystems = [ "x86_64-linux" "aarch64-linux" ];
      forAllSystems = nixpkgs.lib.genAttrs supportedSystems;
    in {
      packages = forAllSystems (system:
        let
          pkgs = nixpkgs.legacyPackages.${system};
        in {
          default = pkgs.runCommand "gemini_live" {
            domain = "gemini_live";
            isHomeAssistantComponent = true;
            propagatedBuildInputs = [ ];
            passthru = {
              domain = "gemini_live";
              isHomeAssistantComponent = true;
            };
          } ''
            mkdir -p $out/custom_components
            cp -r ${./custom_components/gemini_live} $out/custom_components/gemini_live
          '';
        }
      );
    };
}
