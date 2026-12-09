<?php

// The scaled image's config/reverb.php: Reverb's own configuration, with the listening socket open
// to the other Reverb processes in the container (SO_REUSEPORT), so that they share port 8080 and the
// kernel spreads connections across them. Reverb passes these options to ReactPHP's SocketServer.
$config = require base_path('vendor/laravel/reverb/config/reverb.php');
$config['servers']['reverb']['options']['tcp']['so_reuseport'] = true;

return $config;
