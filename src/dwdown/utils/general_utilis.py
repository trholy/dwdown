import os
import re


class Utilities:
    def __init__(self):
        """
        Initializes the Utilities.

        """
    def _string_to_list(
            self,
            obj,
            flatten: bool = False
    ) -> list:
        """
        Converts an object to a list. If the object is a string,
         it returns a list containing that string.
        If the object is already a list, it returns the list. If `flatten` is
         True and the object is a list, it flattens the list.

        :param obj: The object to convert to a list.
        :param flatten: If True, flattens the list if `obj` is a list
         (default is False).
        :return: A list representation of the object.
        """
        if isinstance(obj, str):
            return [obj]
        elif isinstance(obj, list):
            if flatten:
                return self._flatten_list(obj)
            return obj
        else:
            return []

    def _flatten_list(self, obj: list | str) -> list:
        """
        Flattens a list of lists or a string into a single list.

        :param obj: List or string to flatten.
        :return: Flattened list.
        """
        if isinstance(obj, str):
            return [obj]
        elif isinstance(obj, list):
            flattened = []
            for item in obj:
                flattened.extend(self._flatten_list(item))
            return flattened
        else:
            raise TypeError(f"Expected a list or string, but got: {type(obj)}")

    @staticmethod
    def _parse_timestep_and_level(filename: str) -> tuple[int | None, int | None]:
        """
        Parses the DWD timestep/level tokens out of a filename, anchored
         on locating the 3-digit zero-padded timestep token (the "_NNN_"
         convention produced by DateHandler._format_timesteps). The
         level, when present, is the digit token immediately following
         the timestep (e.g. the "1000" in "..._004_1000_relhum.parquet").
         Time-invariant/static fields (e.g. HSURF, SOILTYP) carry no
         timestep token at all, and single/surface-level fields (e.g.
         T_2M) carry a timestep but no level.

        A level is only ever read once a timestep has actually been
         found, so a file with no timestep (whose run token sits right
         before the variable name instead) never has that run token
         misread as a level.

        :param filename: The filename to parse (path or basename accepted).
        :return: (timestep, level) tuple, each None if not present.
        """
        tokens = os.path.basename(filename).split("_")
        timestep_index = next(
            (i for i, token in enumerate(tokens) if re.fullmatch(r"\d{3}", token)),
            None
        )
        if timestep_index is None:
            return None, None

        timestep = int(tokens[timestep_index])
        level = None
        level_index = timestep_index + 1
        if level_index < len(tokens) and re.fullmatch(r"\d+", tokens[level_index]):
            level = int(tokens[level_index])

        return timestep, level
