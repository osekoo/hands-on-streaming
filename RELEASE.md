# Release checklist

- [ ] Confirm copyright holder and choose a license before public release. No open-source license is granted by this candidate.
- [ ] Confirm Kafka UI binding on instructor machine; test default and alternate port.
- [ ] Run `bash scripts/integration.sh local`; retain output.
- [ ] Stop local stack and run `bash scripts/integration.sh cluster`; retain output.
- [ ] Check Windows/WSL2, Linux and macOS (including ARM if applicable).
- [ ] Review public teaching examples and decide whether solutions should be visible. Keep instructor guide private.
- [ ] Update version references and validation status; commit and tag `v1.0.0`.

## Publishing
Create an empty repository on GitHub (private until review is complete). From the extracted project root:

```sh
git init -b main
git add .
git commit -m "Prepare streaming course release"
git remote add origin https://github.com/osekoo/hands-on-streaming.git
git push -u origin main
```

After all checks pass and license is selected:

```sh
git tag -a v1.0.0 -m "Streaming course v1.0.0"
git push origin v1.0.0
```

Create a GitHub release from the tag. Do not publish instructor-only documents.
