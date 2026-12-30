# PiedPeer

Share AI models with people you trust.

![Four computers around one with a strong graphics card, all linked directly. A question and its answer travel along one link, and a copy of an AI model along another.](docs/images/hero.jpg)

One friend has a good GPU. With PiedPeer, the rest of your group can use the models on that machine from their own computers, and copy the model files from each other. There is no company in the middle and no account to create: just your group.

## What you can do with it

- **Use a friend's model.** Your apps talk to PiedPeer on your own computer (it speaks the OpenAI API). The answer is computed on your friend's machine.
- **Share model files.** Download a model from the group, piece by piece, each piece checked. Anyone who has it can pass it on.
- **Chat with your group.** A small group chat and direct messages are built in.
- **Stay in control.** Choose which models each group may use, set limits, pause sharing with one click.

Everything runs through a page in your browser. No terminal needed after the install.

## Be honest with yourself about privacy

PiedPeer is for groups of people who trust each other. Four things are true and will stay true:

- **The computer that runs the model can read your prompt and the answer.** Encryption protects the traffic on the way, and from relays. It does not hide your words from the machine that does the work.
- **Hiding the sender does not hide the content.** If your prompt says who you are, it says who you are.
- **Verification is probabilistic.** There is no proof that another computer really runs the model it claims.
- **Public nodes are untrusted.** PiedPeer has no public mode. Groups are private and by invitation only.

Group members also see each other's IP addresses.

## Where it stands

This is an early version. It works well on one computer in long tests with many simulated people, but **it has not been tested across real home networks yet**, and there is no release to download. Expect rough edges, and do not rely on it for anything important.

## Try it

You need Go 1.26 or newer and `llama-server` from llama.cpp (on a Mac: `brew install llama.cpp`).

```sh
git clone https://github.com/LAB32-AI/PiedPeer.git
cd PiedPeer
scripts/build-release.sh              # builds into dist/
sh scripts/install.sh --from dist/    # installs for your user and asks a few questions
```

The installer asks what you want to set up:

1. **Use it on this computer.** Then: join with an invitation, or create a new group.
2. **Run a relay for my group.** A relay is a small server with a public address that helps members behind home routers reach each other. It serves only the groups you name, and it can never read what passes through.

To see it working in two minutes without installing anything, run `scripts/demo.sh`: it starts two nodes on your machine and lets one use the other's model.

## Inviting a friend

On the Group page, press **Invite a friend** and send them the message it gives you. They install PiedPeer, choose "I have an invitation", and paste it. An invitation works once and for 24 hours.

## License

MIT. See [LICENSE](LICENSE).
