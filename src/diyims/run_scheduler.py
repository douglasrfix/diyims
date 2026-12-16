import os
from multiprocessing import freeze_support, set_start_method

from diyims.scheduler import scheduler_main

freeze_support()
set_start_method("spawn")
roaming = "Roaming"
os.environ["DIYIMS_ROAMING"] = roaming

scheduler_main(roaming)
