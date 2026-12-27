# WhatsApp bridge for People

This repository holds the WhatsApp side of [People](https://github.com/ashishkupadhyay/People11), a messaging app for Windows 11. It builds `whatsapp_bridge.dll`, which the app loads to talk to WhatsApp.

**This is unofficial.** It is not made by, endorsed by or connected with WhatsApp or Meta. It joins your account as a linked device, as WhatsApp's own desktop apps do. WhatsApp may restrict accounts that use unofficial clients, so use it at your own risk.

## What's here

| Folder | What it is |
|---|---|
| `whatsapp-bridge\` | The bridge, in Rust: the C functions People calls, the encrypted message store, and `build_rust.bat`, which builds the DLL. |
| `whatsapp-rust-local\` | A copy of [whatsapp-rust](https://github.com/oxidezap/whatsapp-rust) (MIT licence, see its `LICENSE`), the WhatsApp library the bridge uses. |

## Build it

You don't build this repository on its own. Clone it next to the app as `native`, and the app's Visual Studio build builds the bridge itself. The full steps, the tested tool versions and what to do when a build fails are in the app's README: [Requirements, Get the code, Build and run](https://github.com/ashishkupadhyay/People11#requirements).

In short:

```powershell
git clone https://github.com/ashishkupadhyay/People11.git People
git clone https://github.com/ashishkupadhyay/whatsapp-bridge-for-people.git native
```

To build only the bridge, run `whatsapp-bridge\build_rust.bat` from any terminal. It finds Visual Studio's C++ x64 tools by itself, and rustup installs the Rust version that `whatsapp-bridge\rust-toolchain.toml` names. The DLL goes to `whatsapp-bridge\target\release\whatsapp_bridge.dll`, where the app's build takes it from.
