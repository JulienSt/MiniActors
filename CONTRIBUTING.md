# Contributing to MiniActors

MiniActors is published under the GNU General Public License version 3 only, with the Classpath Exception
(see `LICENSE`). Contributions are welcome, under the contributor agreement
below.

## Contributor agreement

MiniActors accepts contributions only under the Harmony Contributor Assignment
Agreement, Version 1.0, with Outbound License Option Five:

- [Individual variant](docs/legal/harmony-caa-individual-1.0.md), when you
  contribute as a private person.
- [Entity variant](docs/legal/harmony-caa-entity-1.0.md), when you contribute on
  behalf of a company or another organization. If you are an employee, your
  employer either signs the Entity variant or approves your Individual one.

In short: you assign the copyright in your contribution to Julien Stengel. Where
the law does not allow an assignment (for example in Germany, § 29 UrhG), you
grant him an exclusive license instead. He may license the contribution under
any license, and he always also licenses it under the license the project uses
on the day you submit it. You get a broad license back to your own contribution.
The agreement text is binding; this summary is not.

### How to sign

You sign once, in your first merge request:

1. Copy `contributors/TEMPLATE.md` to `contributors/<your-name>.md`.
2. Fill in the agreement version, the variant, your name, your e-mail address,
   the date and, for the Entity variant, the entity and your title. Keep the
   statement of acceptance.
3. Add the file in the same merge request as your first contribution, in a
   commit authored with the e-mail address named in the file.

Nothing is merged before the signed file is part of the merge request. The file
is merged together with your first contribution and covers your later ones.

### Material you do not own

Submit only work whose copyright you own or, for the Entity variant, your entity
or its affiliates own. If a merge request contains anything else (code copied
from another project, generated files, third-party assets), do not include it as
part of your contribution: name it in the merge request description, together
with its origin, its author and its license, and mark it "Not a Contribution".
It is accepted only if its license allows it to be distributed with MiniActors.

## License headers

Every source file starts with the line

```
// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0
```

`sbt checkSpdxHeaders` fails when an own Scala, Java, C or sbt source lacks it, and
`sbt test` runs that check first. Vendored third-party files keep their own
license and are listed in `NOTICE`.

## Trademark

"MiniActors" is a trademark of Julien Stengel. The license covers the code, not
the name.

## Contact

Julien Stengel, stengel.julien@gmail.com
