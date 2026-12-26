#!/bin/bash
set -ex
exec /usr/local/bin/supervisord -c /etc/supervisor/supervisord.conf
