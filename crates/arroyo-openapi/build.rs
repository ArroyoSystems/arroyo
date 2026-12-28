use progenitor::{GenerationSettings, InterfaceStyle};
use std::path::PathBuf;
use std::{env, fs};

// The spec is checked in, rather than generated here from arroyo_api::ApiDoc, because depending on
// arroyo-api from a build script makes cargo compile it and all of its dependencies (including
// DataFusion) an extra time. A test in arroyo-api checks that the spec is up to date.
const API_SPEC: &str = "api-spec.json";

fn main() {
    println!("cargo:rerun-if-changed={API_SPEC}");

    let doc = fs::read_to_string(API_SPEC).unwrap();

    let spec = serde_json::from_str(&doc).unwrap();
    let mut settings = GenerationSettings::new();
    settings.with_interface(InterfaceStyle::Builder);
    let mut generator = progenitor::Generator::new(&settings);

    let tokens = generator.generate_tokens(&spec).unwrap();
    let ast = syn::parse2(tokens).unwrap();
    let content = prettyplease::unparse(&ast);

    let generated = PathBuf::from(env::var("OUT_DIR").unwrap()).join("generated");
    fs::create_dir_all(&generated).unwrap();
    fs::write(generated.join("api-client.rs"), content).unwrap();
}
