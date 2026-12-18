#
# Copyright IBM Corp. 2026 - 2026
# SPDX-License-Identifier: Apache-2.0
#

if [[ "${APP_ENV}" == "saas" || "${APP_ENV}" == "cloud" ]]; then
  source ./util/submit_job_saas.sh
else
  source ./util/submit_job_software.sh
fi
