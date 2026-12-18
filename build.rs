#[path = "src/cloud/registration_origin.rs"]
mod registration_origin;

fn main() {
    // The current name first. Build hosts can still set an older one.
    const SETTINGS: [&str; 3] = [
        "P999K_RELEASE_REGISTRATION_URL",
        "RADIO999K_RELEASE_REGISTRATION_URL",
        "PIGEONMQ_RELEASE_REGISTRATION_URL",
    ];
    for setting in SETTINGS {
        println!("cargo:rerun-if-env-changed={setting}");
    }
    println!("cargo:rerun-if-changed=src/cloud/registration_origin.rs");
    println!("cargo:rerun-if-changed=build.rs");
    let configured = SETTINGS
        .iter()
        .map(|setting| match std::env::var(setting) {
            Ok(value) => value,
            Err(std::env::VarError::NotPresent) => String::new(),
            Err(_) => panic!("{setting} must contain a public HTTPS origin"),
        })
        .find(|value| !value.is_empty())
        .unwrap_or_default();
    let origin = if configured.is_empty() {
        String::new()
    } else {
        registration_origin::https_origin(&configured)
            .expect("invalid release registration origin")
            .to_string()
    };
    println!("cargo:rustc-env=P999K_COMPILED_REGISTRATION_ORIGIN={origin}");
}
