def krunner_label($key): .labels["krunner.forgejo.org/" + $key];
def annotation($key): .annotations["krunner.forgejo.org/" + $key];
def belongs($pool):
  .labels["app.kubernetes.io/managed-by"] == "forgejo-krunner" and
  krunner_label("installation") == $uid and krunner_label("pool-uid") == $pool.uid and
  krunner_label("pool") == $pool.name;

def registered($secret):
  ($secret.name | ltrimstr("runner-")) as $hash |
  ($hash|test("^[a-f0-9]{24}$")) and .ephemeral and
  .name == ("krunner-e-" + $hash) and
  .description == ("forgejo-krunner:" + $uid + ":" + $secret.uid + ":" + $hash) and
  (.id|tostring) == ($secret|annotation("registration-id")) and
  .uuid == ($secret|annotation("runner-uuid"));

def paired($job; $pool; $secret; $registrations):
  .name == ($job|krunner_label("runner")) and .uid == ($job|krunner_label("runner-uid")) and
  .phase == "Running" and belongs($pool) and
  .name == $secret.name and annotation("reservation-uid") == $secret.uid and
  ($job|krunner_label("reservation-uid")) == $secret.uid and ($secret|belongs($pool)) and
  any($registrations[]; registered($secret));

. as [$pools, $control, $jobs, $registrations] |
($control | map(select(.kind=="Pod"))) as $runners |
($control | map(select(.kind=="Secret"))) as $secrets |
length==4 and $count>0 and
all([$jobs,$runners,$secrets,$registrations][]; length==$count) and
($jobs|unique_by(krunner_label("runner-uid"))|length)==$count and
all($jobs[]; . as $job |
  .phase=="Running" and .automount==false and .account=="krunner-job" and
  any($pools[]; . as $pool |
    .namespace==$job.namespace and ($job|belongs($pool)) and
    any($secrets[]; . as $secret |
      any($runners[]; paired($job; $pool; $secret; $registrations)))))
