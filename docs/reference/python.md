<slot>

<!-- In production, the generated pages under python/* fill this slot. -->

::: info
This page serves as a placeholder during development. The production build should fail
if it cannot find the generated Python API documentation.
:::

# Python API Documentation Not Found

This message usually means that the Python API documentation has yet to be built.

> [Install Hatch](https://hatch.pypa.io/latest/install) first.

The easiest way to build the Python API docs is to build them from the current release:

```bash
hatch env create docs
hatch run docs:pip install pysail
hatch run docs:build
```

To generate the documentation from a local checkout, first [build the full project](/development/build/).
Then run these commands.

```bash
hatch env create docs
hatch run docs:install-pysail
hatch run docs:build
```

</slot>
