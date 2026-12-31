# Cross-section prototype

Throwaway scripts behind the plan in #150: model a cross section from strike and dip, and compare
it with section B–B′–B″ on the USGS map of Oakland (MF-2342). This branch shares no history with
`main` and isn't meant to be merged. The code is terse and only handles this one section.

![Comparison with the USGS section](bb-comparison.png)

![Mockup of the profile](mockup.png)

## Running it

```bash
pip install -r requirements.txt

# The map database, which includes the section as an ArcInfo coverage, oak-xsb.e00
mkdir -p mf2342/x
curl -O https://pubs.usgs.gov/mf/2000/2342/mf2342c.tgz
tar xzf mf2342c.tgz -C mf2342/x

for part in x oe lt sl; do python cache.py $part; done
python diag.py   # prints the accuracy table and writes res.pkl
python fig.py    # writes bb-comparison.png

# Writes mock3.html. Needs a checkout of main for unit names and colors
UNDERFOOT=~/path/to/underfoot python mock3.py
```

`MODE=flip python diag.py` reverses every dip and `MODE=nofault python diag.py` ignores faults.
Both are checks that the dips and faults are what make the difference.

## Files

- `model.py`: the model. `direction` averages nearby dips, `run` extends the units down, and
  `truth` looks up the unit in the USGS section. This is the part to port.
- `diag.py`, `fig.py`: accuracy by depth, and the comparison figure.
- `mock3.py`: the mockup with slanted, fading colors and fans. It runs the first part of `mock.py`.
- `register.py`: finds the line of section on the ground and the terrain along it. Its output is
  here as `line.json` and `prof.npz`, so it only needs running to redo that. It starts from
  coordinates of the map corners and the line on the published map sheet's PDF.
- `check_strike.py`: checks that strike follows the right-hand rule, from which way beds dip near
  synclines and anticlines.
- `cache.py`: cuts the database down to what's near the line.

## Things to know

- Nothing here was tuned to the USGS section: the settings in `model.py` were fixed before scoring.
- `straight` extends each contact at the angle measured at the surface, and `smooth` lets the angle
  change with depth. They're about as accurate as each other down to 500 m, but `smooth` fills in
  less, so #150 describes `straight`.
- `drape` is the comparison where every contact goes straight down.
