use cortexkit_windows_program_info::{embed, module_name, Program};

#[path = "build/provenance.rs"]
mod provenance;

fn main() {
    // On Windows, people see this name instead of the file's, for example when the
    // firewall asks.
    embed(&Program {
        file: "ck-colliculus",
        description: module_name("colliculus"),
        version: env!("CARGO_PKG_VERSION"),
    });
    provenance::stamp();
}
