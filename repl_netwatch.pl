#!/usr/bin/perl
#------------------------------------------------------------------------------
# repl_netwatch.pl - Monitor the PostgreSQL replication link between two nodes:
#                    detect outages and degradations of the walsender <->
#                    walreceiver stream and of the IP path to the peer.
#
# Run it on each node (primary and standby), with the IP of the other node:
#     repl_netwatch.pl --peer 192.0.2.20 --log /var/log/repl_netwatch.log
#
# Sources used at each sample (every 2 s by default):
#   - ss -tinoe : TCP state of the replication stream (port 5432) to the peer:
#                 silence (lastrcv/lastack), RTO backoff, retransmissions and
#                 DSACK, zero window, Recv-Q/Send-Q, bytes received/read;
#   - ping      : IP reachability of the peer (tells "path down" apart from
#                 "stream alone blocked");
#   - ethtool -S: receive drops of the local NIC carrying the stream (e.g.
#                 vmxnet3 "pkts rx OOB"), per queue: packets dropped before
#                 they reach the kernel are invisible to ss and sar;
#   - psql      : (optional) PostgreSQL view: age of the last replication
#                 message, sessions waiting on SyncRep, unsent/unwritten WAL.
#
# The log is deliberately compact: one summary line per hour, and detailed
# lines only during an incident (then spaced out if it lasts).
# Built-in size-based rotation (--max-size, --keep).
#------------------------------------------------------------------------------
use strict;
use warnings;
use Getopt::Long qw(:config no_ignore_case bundling);
use POSIX qw(strftime);
use Time::HiRes qw(time sleep);

my $VERSION = '1.5';

#------------------------------------------------------------------------------
# Options
#------------------------------------------------------------------------------
my %o = (
	peer          => '',
	port          => 5432,
	interval      => 2,      # seconds between two samples
	log           => '/var/log/repl_netwatch.log',
	'max-size'    => 20,     # MB per log file
	keep          => 3,      # number of log files kept after rotation
	summary       => 3600,   # period of the summary lines (s)
	'silence-warn'=> 12,     # s without any packet from the peer on the stream -> DEGRADED
	'silence-crit'=> 20,     # s without any packet from the peer on the stream -> OUTAGE
	'backoff-warn'=> 2,      # consecutive RTO expirations without ACK -> DEGRADED
	'backoff-crit'=> 3,      # consecutive RTO expirations without ACK -> OUTAGE
	'retrans-warn'=> 20,     # real retransmissions (excluding DSACK) over the window -> DEGRADED
	'retrans-window'=> 60,   # sliding window (s) used to count retransmissions
	'rtt-warn'    => 5,      # ms (ping rtt) -> DEGRADED
	'ping-crit'   => 3,      # consecutive lost pings -> OUTAGE
	'recvq-samples'=> 3,     # Recv-Q > 0 and nothing read by the process for N samples -> stuck reader?
	clear         => 3,      # consecutive OK samples needed to close an incident
	'detail-secs' => 120,    # duration of per-sample logging at the start of an incident
	'repeat-secs' => 60,     # then one line every N s while it lasts
	'pg-conn'     => '',     # psql connection string (empty = no PostgreSQL check)
	'syncrep-warn'=> 1,      # s of observed SyncRep wait / stalled write_lsn -> DEGRADED (lower bound: >= 1 interval)
	'syncrep-crit'=> 5,      # s of observed SyncRep wait / stalled write_lsn -> OUTAGE
	'no-ping'     => 0,
	iface         => '',     # NIC to watch (default: interface of the route to the peer)
	'no-nic'      => 0,      # disable the NIC drop check
	'nic-drop-warn'=> 50,    # NIC receive drops in one sample -> DEGRADED
	foreground    => 0,      # also copy log lines to standard output
);

GetOptions(\%o,
	'peer|p=s', 'port|P=i', 'interval|i=f', 'log|l=s', 'max-size=f', 'keep=i',
	'summary=i', 'silence-warn=f', 'silence-crit=f', 'backoff-warn=i', 'backoff-crit=i',
	'retrans-warn=i', 'retrans-window=i',
	'rtt-warn=f', 'ping-crit=i', 'recvq-samples=i', 'clear=i', 'detail-secs=i',
	'repeat-secs=i', 'pg-conn=s', 'syncrep-warn=f', 'syncrep-crit=f', 'no-ping',
	'iface=s', 'no-nic', 'nic-drop-warn=i', 'foreground|f', 'help|h', 'version|V',
) or usage(1);
usage(0) if $o{help};
if ($o{version}) { print "repl_netwatch.pl v$VERSION\n"; exit 0; }
usage(1, "--peer is mandatory") if !$o{peer};
usage(1, "--peer must be an IPv4 address") if $o{peer} !~ /^\d{1,3}(?:\.\d{1,3}){3}$/;
usage(1, "--interval must be >= 0.5") if $o{interval} < 0.5;
usage(1, "--silence-warn must be < --silence-crit") if $o{'silence-warn'} >= $o{'silence-crit'};

# No "ss -p": it walks /proc/*/fd of ALL processes (expensive with thousands of
# backends). We use the socket inode (-e) instead and only look up the owning
# process when a new connection shows up.
my $SS_CMD   = $ENV{REPL_NETWATCH_SS}   || "ss -tinoeH state established dst $o{peer}";
my $PING_CMD = $ENV{REPL_NETWATCH_PING} || "ping -n -q -c 1 -W 1 $o{peer}";
# NIC carrying the replication stream: interface of the route to the peer
my $IFACE = $o{iface};
if (!$IFACE && !$o{'no-nic'}) {
	my $r = `ip -o route get $o{peer} 2>/dev/null`;
	($IFACE) = $r =~ /\bdev\s+(\S+)/;
}
usage(1, "--iface: invalid interface name") if $IFACE && $IFACE !~ /^[\w.\-:@]+$/;
my $ETHTOOL_CMD = $ENV{REPL_NETWATCH_ETHTOOL} || 'ethtool -S %s';
my $nic_on = 0;   # NIC drop check active (set at startup)

my @LEVEL = ('OK', 'DEGRADED', 'OUTAGE');

#------------------------------------------------------------------------------
# Log file with size-based rotation
#------------------------------------------------------------------------------
my $LOG;
sub log_open
{
	open($LOG, '>>', $o{log}) or die "FATAL: cannot open $o{log}: $!\n";
	my $old = select($LOG); $| = 1; select($old);
}

sub log_rotate
{
	close($LOG);
	for (my $i = $o{keep} - 1; $i >= 1; $i--) {
		rename("$o{log}.$i", "$o{log}." . ($i + 1)) if -e "$o{log}.$i";
	}
	rename($o{log}, "$o{log}.1");
	unlink("$o{log}." . ($o{keep} + 1));
	log_open();
}

sub ts
{
	my $t = shift // time;
	return strftime('%Y-%m-%d %H:%M:%S', localtime($t)) . sprintf('.%03d', ($t - int($t)) * 1000);
}

sub logmsg
{
	my ($tag, $msg) = @_;
	my $line = sprintf("%s [%s] %s\n", ts(), $tag, $msg);
	print $LOG $line;
	print $line if $o{foreground};
	log_rotate() if tell($LOG) > $o{'max-size'} * 1024 * 1024;
}

#------------------------------------------------------------------------------
# Collection: replication TCP stream to the peer (ss)
#------------------------------------------------------------------------------
sub proc_desc
{
	my $pid = shift;
	return '' if !$pid;
	my $cmd = '';
	if (open(my $fh, '<', "/proc/$pid/cmdline")) {
		local $/; $cmd = <$fh> // ''; close($fh);
		$cmd =~ s/\0+/ /g; $cmd =~ s/\s+$//;
	}
	return $cmd;
}

# Cache: socket inode -> [pid, command line]; pid 0 = not found
my %ino_owner;

# Find the walsender/walreceiver owning the given inodes: only the file
# descriptors of processes whose command line contains walsender/walreceiver
# are read.
sub resolve_inodes
{
	my %want = map { $_ => 1 } @_;
	return if !%want;
	if (opendir(my $dh, '/proc')) {
		while (defined(my $pid = readdir($dh))) {
			next if $pid !~ /^\d+$/;
			my $cmd = proc_desc($pid);
			next if $cmd !~ /wal(?:sender|receiver)/;
			opendir(my $fdh, "/proc/$pid/fd") or next;
			while (defined(my $fd = readdir($fdh))) {
				my $lnk = readlink("/proc/$pid/fd/$fd") // next;
				next if $lnk !~ /^socket:\[(\d+)\]$/ || !$want{$1};
				$ino_owner{$1} = [ $pid, $cmd ];
				delete $want{$1};
			}
			closedir($fdh);
			last if !%want;
		}
		closedir($dh);
	}
	# inodes without a known owner: remembered so we do not rescan at every sample
	$ino_owner{$_} = [ 0, '' ] foreach keys %want;
}

# Return the list of streams, or undef if ss failed / was interrupted
sub collect_flows
{
	my @out = `$SS_CMD 2>/dev/null`;
	return undef if $? != 0;
	my (@flows, $cur);
	foreach my $l (@out) {
		chomp $l;
		next if $l =~ /^\s*$/;
		if ($l !~ /^\s/) {
			# Socket line: Recv-Q Send-Q Local:Port Peer:Port [timer:(...)] [ino:...]
			$cur = undef;   # an info line must never be attached to the wrong socket
			my @f = split(/\s+/, $l);
			next if @f < 4;
			my ($lport) = $f[2] =~ /:(\d+)$/;
			my ($rport) = $f[3] =~ /:(\d+)$/;
			next if !defined $lport || !defined $rport;
			next if $lport != $o{port} && $rport != $o{port};
			$cur = {
				recvq => $f[0], sendq => $f[1], local => $f[2], remote => $f[3],
				side  => ($lport == $o{port}) ? 'server' : 'client',
				key   => "$f[2]>$f[3]",
				lastrcv => 0, lastack => 0, lastsnd => 0, unacked => 0,
				retrans_cur => 0, retrans_tot => 0, dsack => 0, backoff => 0, persist => 0, rto => 0, rtt => 0,
				bytes_received => 0, bytes_acked => 0, raw => $l,
			};
			$cur->{ino} = $1 if $l =~ /\bino:(\d+)/;
			$cur->{pid} = $1 if $l =~ /pid=(\d+)/;
			if ($l =~ /timer:\(on,[^,]+,(\d+)\)/) {
				# retransmission timer armed; 3rd field = consecutive retransmissions without ACK
				$cur->{backoff} = $1;
			} elsif ($l =~ /timer:\(persist,[^,]+,(\d+)\)/) {
				# peer receive window is zero: it acknowledges but no longer reads
				$cur->{persist} = $1 + 1;
			}
			push(@flows, $cur);
		} elsif ($cur) {
			$cur->{raw} .= "\n$l";
			foreach my $k (qw(lastrcv lastack lastsnd unacked rto bytes_received bytes_acked)) {
				$cur->{$k} = $1 if $l =~ /\b$k:(\d+)/;
			}
			$cur->{rtt} = $1 if $l =~ /\brtt:([\d.]+)\//;
			($cur->{retrans_cur}, $cur->{retrans_tot}) = ($1, $2) if $l =~ /\bretrans:(\d+)\/(\d+)/;
			$cur->{dsack} = $1 if $l =~ /\bdsack_dups:(\d+)/;
		}
	}
	# Owner of each socket (lookup only for new inodes)
	resolve_inodes(grep { $_ && !exists $ino_owner{$_} } map { $_->{ino} } @flows);
	my %live = map { ($_->{ino} // '') => 1 } @flows;
	delete @ino_owner{ grep { !$live{$_} } keys %ino_owner };
	foreach my $f (@flows) {
		if (!$f->{pid} && $f->{ino} && $ino_owner{$f->{ino}}) {
			$f->{pid} = $ino_owner{$f->{ino}}[0];
		}
		$f->{proc} = $f->{pid} ? (($f->{ino} && $ino_owner{$f->{ino}}[1]) || proc_desc($f->{pid})) : '';
	}
	# When the replication processes can be identified, keep only them.
	my @repl = grep { $_->{proc} =~ /wal(?:sender|receiver)/ } @flows;
	return @repl ? \@repl : \@flows;
}

#------------------------------------------------------------------------------
# Collection: ping the peer
#------------------------------------------------------------------------------
sub do_ping
{
	return (undef, undef) if $o{'no-ping'};
	my $out = `$PING_CMD 2>&1`;
	my $ok = ($? == 0) ? 1 : 0;
	my ($rtt) = $out =~ m{=\s*[\d.]+/([\d.]+)/};
	return ($ok, $rtt);
}

#------------------------------------------------------------------------------
# Collection: receive drops of the local NIC (ethtool -S)
#------------------------------------------------------------------------------
# Counters are driver specific. vmxnet3 exposes per-queue sections
# ("Rx Queue#: N") with "pkts rx OOB" (dropped by the hypervisor because the
# receive ring had no free buffer), "drv dropped rx total" and "rx buf alloc
# fail". For other drivers, any receive counter named like a drop/discard/miss/
# no-buffer/fifo counter is summed. Returns { total, q => { queue => value } }
# or undef when the command fails or no known counter exists.
sub nic_read
{
	return undef if !$IFACE;
	my $cmd = sprintf($ETHTOOL_CMD, $IFACE);
	my @out = `$cmd 2>/dev/null`;
	return undef if $? != 0;
	my ($sect, $found, %q) = ('', 0);
	my $total = 0;
	foreach my $l (@out) {
		if ($l =~ /^\s*(Rx|Tx)\s+Queue#:\s*(\d+)/i) { $sect = lc($1) . $2; next; }
		next if $l !~ /^\s*([^:]+?):\s*(\d+)\s*$/;
		my ($name, $val) = ($1, $2);
		my $is_drop;
		if ($sect =~ /^rx(\d+)$/) {
			$is_drop = ($name =~ /\bOOB\b|drv dropped rx total|rx buf alloc fail/i);
		} elsif ($sect eq '') {
			$is_drop = ($name =~ /rx/i && $name !~ /tx/i
				&& $name =~ /drop|discard|miss|no_?buf|out_of_buffer|\boob\b|fifo/i);
		}
		next if !$is_drop;
		$found++;
		$total += $val;
		my $qn = ($sect =~ /^rx(\d+)$/) ? $1 : ($name =~ /(?:queue|q)_?(\d+)/i ? $1 : 'all');
		$q{$qn} += $val;
	}
	return undef if !$found;
	return { total => $total, q => \%q };
}

# Delta of the NIC drop counters since the previous sample
my $nic_prev;
sub nic_delta
{
	my $cur = nic_read() or return undef;
	my $d = { total => 0, q => {}, abs => $cur->{total} };
	if ($nic_prev) {
		$d->{total} = $cur->{total} - $nic_prev->{total};
		$d->{total} = 0 if $d->{total} < 0;   # counters reset (driver reload)
		foreach my $qn (keys %{ $cur->{q} }) {
			my $v = $cur->{q}{$qn} - ($nic_prev->{q}{$qn} // 0);
			$d->{q}{$qn} = $v if $v > 0;
		}
	}
	$nic_prev = $cur;
	return $d;
}

sub fmt_queues
{
	my ($q, $max) = @_;
	my @k = sort { $q->{$b} <=> $q->{$a} } grep { $q->{$_} > 0 } keys %$q;
	splice(@k, $max) if $max && @k > $max;
	return join(',', map { ($_ eq 'all' ? 'all' : "q$_") . ":+$q->{$_}" } @k);
}

#------------------------------------------------------------------------------
# Collection: system-wide TCP retransmissions (/proc/net/snmp)
#------------------------------------------------------------------------------
sub sys_retrans
{
	open(my $fh, '<', '/proc/net/snmp') or return undef;
	my ($hdr, $val);
	while (my $l = <$fh>) {
		next if $l !~ /^Tcp:/;
		if (!$hdr) { $hdr = $l; next; }
		$val = $l; last;
	}
	close($fh);
	return undef if !$hdr || !$val;
	my @h = split(/\s+/, $hdr);
	my @v = split(/\s+/, $val);
	for my $i (0 .. $#h) { return $v[$i] if $h[$i] eq 'RetransSegs'; }
	return undef;
}

#------------------------------------------------------------------------------
# Collection (optional): PostgreSQL view
#------------------------------------------------------------------------------
sub pg_check
{
	return undef if !$o{'pg-conn'};
	# Primary: age of the last reply from the peer | number of sessions in SyncRep
	#          | list of pid:xact_start (to measure the wait by successive
	#          observations, not through query_start) | flushed WAL not yet sent
	#          (bytes) | WAL sent but not yet written by the peer | peer write_lsn
	# Standby: age of the last message received from the primary
	my $rep = "FROM pg_stat_replication WHERE client_addr = '$o{peer}'::inet AND state = 'streaming'";
	my $sql = "SELECT CASE WHEN pg_is_in_recovery() THEN 'standby|' || "
		. "coalesce((SELECT round(extract(epoch FROM now()-last_msg_receipt_time)::numeric,1)::text "
		. "FROM pg_stat_wal_receiver),'-') || '|0||-|-|-' "
		. "ELSE 'primary|' || coalesce((SELECT round(max(extract(epoch FROM now()-reply_time))::numeric,1)::text $rep),'-') "
		. "|| '|' || (SELECT count(*) FROM pg_stat_activity WHERE wait_event = 'SyncRep') "
		. "|| '|' || coalesce((SELECT string_agg(pid || ':' || (extract(epoch FROM xact_start)*1000000)::bigint, ',') "
		. "FROM pg_stat_activity WHERE wait_event = 'SyncRep'),'') "
		. "|| '|' || coalesce((SELECT pg_wal_lsn_diff(pg_current_wal_flush_lsn(), sent_lsn)::bigint::text $rep LIMIT 1),'-') "
		. "|| '|' || coalesce((SELECT pg_wal_lsn_diff(sent_lsn, write_lsn)::bigint::text $rep LIMIT 1),'-') "
		. "|| '|' || coalesce((SELECT pg_wal_lsn_diff(write_lsn, '0/0')::bigint::text $rep LIMIT 1),'-') END";
	local $ENV{PGCONNECT_TIMEOUT} = 2;
	local $ENV{PGOPTIONS} = '-c statement_timeout=2000';
	my $conn = $o{'pg-conn'};
	$conn =~ s/'/'\\''/g;
	my $out = `psql -XAtq -d '$conn' -c "$sql" 2>&1`;
	chomp $out;
	return { err => (split(/\n/, $out))[0] || 'psql error' } if $? != 0;
	my ($role, $age, $sr_n, $sr_list, $unsent, $unwritten, $write) = split(/\|/, $out, -1);
	return {
		role => $role // '?', age => $age // '-', sr_n => $sr_n || 0,
		sr_keys => [ grep { /\S/ } split(/,/, $sr_list // '') ],
		unsent => $unsent // '-', unwritten => $unwritten // '-', write => $write // '-',
	};
}

#------------------------------------------------------------------------------
# Evaluation of a sample
#------------------------------------------------------------------------------
my %prev_retrans;   # stream key -> history of [time, retrans total, dsack total]
my %recvq_hist;     # stream key -> [bytes read by the process, samples without progress]
my %known_flows;    # stream key -> 1
my $ping_fail_seq = 0;

sub evaluate
{
	my ($flows, $ping_ok, $ping_rtt, $pg, $nic) = @_;
	my ($level, @why) = (0);
	my $raise = sub { my ($l, $m) = @_; $level = $l if $l > $level; push(@why, $m); };

	# Ping
	if (defined $ping_ok) {
		if ($ping_ok) {
			$ping_fail_seq = 0;
			$raise->(1, sprintf('slow ping %.2fms', $ping_rtt))
				if defined $ping_rtt && $ping_rtt > $o{'rtt-warn'};
		} else {
			$ping_fail_seq++;
			$raise->($ping_fail_seq >= $o{'ping-crit'} ? 2 : 1, "ping lost x$ping_fail_seq");
		}
	}

	# TCP streams
	if (!@$flows) {
		$raise->(1, "no established replication connection to $o{peer}:$o{port}");
	}
	foreach my $f (@$flows) {
		my $k = $f->{key};
		# silence = time since the last packet received from the peer on this stream
		my $silence = (($f->{lastrcv} < $f->{lastack}) ? $f->{lastrcv} : $f->{lastack}) / 1000;
		$f->{silence} = $silence;
		if ($silence >= $o{'silence-crit'}) {
			$raise->(2, sprintf('stream %s silent for %.1fs', $k, $silence));
		} elsif ($silence >= $o{'silence-warn'}) {
			$raise->(1, sprintf('stream %s silent for %.1fs', $k, $silence));
		}
		# backoff = consecutive RTO expirations (>= 200 ms without ACK each). The "tail
		# loss probe" (a timer of a few ms) does not increment backoff: it is not counted.
		if ($f->{backoff} >= $o{'backoff-crit'}) {
			$raise->(2, "stream $k: $f->{backoff} consecutive RTO expirations without ACK");
		} elsif ($f->{backoff} >= $o{'backoff-warn'}) {
			$raise->(1, "stream $k: $f->{backoff} consecutive RTO expirations without ACK");
		}
		# Real retransmissions = retransmissions - duplicates reported by DSACK (useless
		# resends, typically tail loss probes racing the peer's delayed ACKs), over a
		# sliding window: a few isolated retransmissions are normal.
		my $hist = $prev_retrans{$k} //= [];
		my $d = @$hist ? $f->{retrans_tot} - $hist->[-1][1] : 0;
		$f->{retrans_delta} = $d > 0 ? $d : 0;
		my $ds = @$hist ? $f->{dsack} - $hist->[-1][2] : 0;
		$f->{dsack_delta} = $ds > 0 ? $ds : 0;
		push(@$hist, [ time, $f->{retrans_tot}, $f->{dsack} ]);
		shift(@$hist) while @$hist > 1 && $hist->[0][0] < time - $o{'retrans-window'};
		my $real = ($hist->[-1][1] - $hist->[0][1]) - ($hist->[-1][2] - $hist->[0][2]);
		# start of the window: incident baseline, so that the losses that led to the
		# alert are counted in the END line
		$f->{win_base} = [ $hist->[0][1], $hist->[0][2] ];
		$f->{retrans_real} = $real > 0 ? $real : 0;
		# Alert only while new real losses appear in the current sample: a single
		# burst must not keep the incident open for the whole window.
		$f->{new_real} = $f->{retrans_delta} - $f->{dsack_delta};
		$f->{new_real} = 0 if $f->{new_real} < 0;
		$raise->(1, "stream $k: +$f->{new_real} real retransmissions in this sample ($f->{retrans_real} over $o{'retrans-window'}s, excluding DSACK)")
			if $f->{retrans_real} >= $o{'retrans-warn'} && $f->{new_real} > 0;
		# NB: the smoothed TCP rtt (ss) is inflated by delayed ACKs: measured but not used to alert.
		$raise->(1, "stream $k: peer TCP window full (probes x$f->{persist}): remote process no longer reading?")
			if $f->{persist} >= 2;
		# Stuck local reader: data is waiting in Recv-Q and the process has read nothing
		# for N samples. Bytes read by the process = bytes_received - Recv-Q: a healthy
		# reader makes this value grow even if the queue is never empty at sampling time
		# (small status messages arriving continuously).
		my $consumed = $f->{bytes_received} - $f->{recvq};
		my $h = $recvq_hist{$k} //= [ -1, 0 ];
		if ($f->{recvq} > 0 && $consumed == $h->[0]) { $h->[1]++; } else { $h->[1] = ($f->{recvq} > 0) ? 1 : 0; }
		$h->[0] = $consumed;
		if ($h->[1] >= $o{'recvq-samples'}) {
			$f->{proc_stuck} = 1;
			# stuck longer than silence-crit: same effect as an outage for COMMITs
			$raise->(($h->[1] * $o{interval} >= $o{'silence-crit'}) ? 2 : 1, "stream $k: nothing read by the local process for $h->[1] samples while $f->{recvq} bytes are waiting in Recv-Q");
		}
	}

	# Local NIC receive drops (packets lost before reaching the kernel)
	if ($nic && $nic->{total} >= $o{'nic-drop-warn'}) {
		$raise->(1, "NIC $IFACE: +$nic->{total} receive drops in this sample (" . fmt_queues($nic->{q}, 4) . ")");
	}

	# PostgreSQL
	if ($pg) {
		if ($pg->{err}) {
			$raise->(1, "psql: $pg->{err}");
		} elsif ($pg->{age} ne '-' && $pg->{age} >= $o{'silence-crit'}) {
			$raise->(2, "PG($pg->{role}): last replication message $pg->{age}s ago");
		} elsif ($pg->{age} ne '-' && $pg->{age} >= $o{'silence-warn'}) {
			$raise->(1, "PG($pg->{role}): last replication message $pg->{age}s ago");
		}
		pg_syncrep_eval($pg, $raise) if !$pg->{err} && $pg->{role} eq 'primary';
	}
	return ($level, \@why);
}

# SyncRep wait measured by successive observations: a session (pid + transaction
# start) seen in SyncRep over several samples has been waiting for at least the
# time elapsed since its first observation. Independent of query_start, which
# includes the execution time of the statement.
my %sr_first;                       # "pid:xact_start" -> first observation
my ($wr_last, $wr_since) = ('', 0); # peer write_lsn and time of its last progress
sub pg_syncrep_eval
{
	my ($pg, $raise) = @_;
	my $now = time;
	my %cur = map { $_ => 1 } @{ $pg->{sr_keys} };
	delete @sr_first{ grep { !$cur{$_} } keys %sr_first };
	$sr_first{$_} //= $now foreach keys %cur;
	my $obs = 0;
	foreach (values %sr_first) { $obs = $now - $_ if $now - $_ > $obs; }
	$pg->{sr_obs} = $obs;

	# Peer write position no longer progressing while WAL is waiting for it
	my $pending = ($pg->{unsent} =~ /^\d+$/ ? $pg->{unsent} : 0) + ($pg->{unwritten} =~ /^\d+$/ ? $pg->{unwritten} : 0);
	if ($pg->{write} ne $wr_last) { ($wr_last, $wr_since) = ($pg->{write}, $now); }
	$pg->{wstall} = ($pg->{write} =~ /^\d+$/ && $pending > 0) ? $now - $wr_since : 0;
	$pg->{pending} = $pending;

	foreach my $c ([ $pg->{sr_obs}, sprintf('PG: session(s) waiting on SyncRep observed over several samples, oldest for >= %.1fs (%d waiting)', $pg->{sr_obs}, $pg->{sr_n}) ],
	               [ $pg->{wstall}, sprintf('PG: standby write_lsn stalled for >= %.1fs with %d bytes of WAL pending (unsent: %s, unwritten: %s)', $pg->{wstall}, $pending, $pg->{unsent}, $pg->{unwritten}) ]) {
		next if $c->[0] <= 0;
		if ($c->[0] >= $o{'syncrep-crit'}) { $raise->(2, $c->[1]); }
		elsif ($c->[0] >= $o{'syncrep-warn'}) { $raise->(1, $c->[1]); }
	}
	# Locate the blockage when the network shows nothing
	if ($pg->{wstall} >= $o{'syncrep-warn'} || $pg->{sr_obs} >= $o{'syncrep-warn'}) {
		if ($pg->{unsent} =~ /^\d+$/ && $pg->{unsent} > 0) {
			$pg->{diag} = 'WAL flushed but not sent by the walsender (walsender asleep: lost wakeup, fixed in PostgreSQL 16.16?)';
		} elsif ($pg->{unwritten} =~ /^\d+$/ && $pg->{unwritten} > 0) {
			$pg->{diag} = 'WAL sent but not yet written/acknowledged by the standby (walreceiver busy, slow fdatasync?)';
		}
	}
}

# Plain-language diagnosis built from the clues of the sample
sub diagnosis
{
	my ($level, $flows, $ping_ok, $pg, $nic) = @_;
	return 'data received but not read: local PostgreSQL process stuck?'
		if grep { $_->{proc_stuck} } @$flows;
	return 'peer acknowledges but no longer reads (zero window): remote PostgreSQL process stuck?'
		if grep { $_->{persist} >= 2 } @$flows;
	# Blockage seen by PostgreSQL while the TCP stream is healthy
	return "$pg->{diag}; network healthy"
		if $pg && $pg->{diag}
		&& !grep { $_->{backoff} >= $o{'backoff-warn'} || ($_->{silence} // 0) >= $o{'silence-warn'} } @$flows;
	return "packets dropped by the local NIC before reaching the kernel (receive buffers exhausted: vCPU scheduling latency, IRQ placement, ring size?)"
		if $nic && $nic->{total} >= $o{'nic-drop-warn'}
		&& !grep { $_->{backoff} >= $o{'backoff-warn'} || ($_->{silence} // 0) >= $o{'silence-warn'} } @$flows;
	return '' if $level < 2;
	return 'IP path to the peer is down (ping KO and stream blocked)'
		if defined $ping_ok && !$ping_ok && $ping_fail_seq >= $o{'ping-crit'};
	return 'replication stream blocked while the peer answers ping (stream-specific outage: stateful device, LACP/teaming hash, ...)'
		if defined $ping_ok && $ping_ok;
	return 'replication stream blocked';
}

sub metrics_line
{
	my ($flows, $ping_ok, $ping_rtt, $pg, $nic) = @_;
	my @p;
	push(@p, defined $ping_ok ? ($ping_ok ? sprintf('ping=%.2fms', $ping_rtt // 0) : 'ping=KO') : ());
	push(@p, "nic_rx_drops=+$nic->{total}" . ($nic->{total} ? '(' . fmt_queues($nic->{q}, 4) . ')' : '')) if $nic;
	foreach my $f (@$flows) {
		push(@p, sprintf('[%s %s silence=%.1fs unacked=%d backoff=%d persist=%d retrans=%d/%d(+%d dsack+%d real_window=%d) rto=%d rtt=%.2f recvq=%d sendq=%d]',
			$f->{side}, $f->{key}, $f->{silence} // 0, $f->{unacked}, $f->{backoff}, $f->{persist},
			$f->{retrans_cur}, $f->{retrans_tot}, $f->{retrans_delta} // 0, $f->{dsack_delta} // 0, $f->{retrans_real} // 0,
			$f->{rto}, $f->{rtt}, $f->{recvq}, $f->{sendq}));
	}
	if ($pg) {
		if ($pg->{err}) { push(@p, 'pg=KO'); }
		elsif ($pg->{role} eq 'primary') {
			push(@p, sprintf('pg=primary:age=%ss:syncrep=%d:obs=%.1fs:unsent=%s:unwritten=%s:write_stalled=%.1fs',
				$pg->{age}, $pg->{sr_n}, $pg->{sr_obs} // 0, $pg->{unsent}, $pg->{unwritten}, $pg->{wstall} // 0));
		} else { push(@p, "pg=$pg->{role}:age=$pg->{age}s"); }
	}
	return join(' ', @p);
}

# Detailed snapshot (raw ss output + process state) at the start of an incident
sub snapshot
{
	my $flows = shift;
	foreach my $f (@$flows) {
		logmsg('SNAP', "  | $_") foreach split(/\n/, $f->{raw});
		next if !$f->{pid};
		logmsg('SNAP', "  | pid=$f->{pid} cmd=$f->{proc}") if $f->{proc};
		foreach my $file ('wchan', 'stack') {
			if (open(my $fh, '<', "/proc/$f->{pid}/$file")) {
				my @l = <$fh>; close($fh);
				chomp @l;
				logmsg('SNAP', "  | $file: " . join(' <- ', map { s/^\[<[0-9a-f]+>\]\s*//r } grep { /\S/ } @l)) if @l;
			}
		}
		if (open(my $fh, '<', "/proc/$f->{pid}/status")) {
			while (<$fh>) { if (/^State:\s*(.*)/) { logmsg('SNAP', "  | state: $1"); last; } }
			close($fh);
		}
	}
}

#------------------------------------------------------------------------------
# Main loop
#------------------------------------------------------------------------------
my %sum;  # statistics of the summary period
sub sum_reset
{
	%sum = (start => time, n => 0, rtt_n => 0, rtt_sum => 0, rtt_min => undef, rtt_max => 0,
		ping_n => 0, ping_lost => 0, retrans => 0, dsack => 0, real => 0, nic => 0, nicq => {}, silence_max => 0, incidents => 0,
		reconnect => 0, sys_retrans0 => sys_retrans(), degraded_s => 0, cut_s => 0);
}

sub sum_line
{
	my $nflows = shift;
	my $sr = sys_retrans();
	my $sysd = (defined $sr && defined $sum{sys_retrans0}) ? $sr - $sum{sys_retrans0} : '?';
	my $nic = $nic_on ? sprintf(' nic_rx_drops=%d%s', $sum{nic}, $sum{nic} ? '(' . fmt_queues($sum{nicq}, 4) . ')' : '') : '';
	logmsg('SUMMARY', sprintf('%ds: samples=%d tcp_rtt_ms min/avg/max=%s ping_lost=%d/%d stream_retrans=%d dsack=%d real_retrans=%d system_retrans=%s%s max_silence=%.1fs incidents=%d reconnections=%d degraded_time=%ds outage_time=%ds streams=%d',
		time - $sum{start}, $sum{n},
		$sum{rtt_n} ? sprintf('%.2f/%.2f/%.2f', $sum{rtt_min}, $sum{rtt_sum} / $sum{rtt_n}, $sum{rtt_max}) : '-',
		$sum{ping_lost}, $sum{ping_n}, $sum{retrans}, $sum{dsack}, $sum{real}, $sysd, $nic, $sum{silence_max},
		$sum{incidents}, $sum{reconnect}, $sum{degraded_s}, $sum{cut_s}, $nflows));
	sum_reset();
}

my $running = 1;
my $last_nflows = 0;
$SIG{TERM} = $SIG{INT} = sub { $running = 0; };
$SIG{HUP}  = sub { close($LOG); log_open(); };

log_open();
logmsg('START', sprintf('repl_netwatch v%s peer=%s port=%d interval=%ss thresholds: silence=%s/%ss backoff=%d/%d retrans=%d/%ds rtt=%sms ping=%d pg=%s nic=%s',
	$VERSION, $o{peer}, $o{port}, $o{interval}, $o{'silence-warn'}, $o{'silence-crit'},
	$o{'backoff-warn'}, $o{'backoff-crit'}, $o{'retrans-warn'}, $o{'retrans-window'}, $o{'rtt-warn'}, $o{'ping-crit'}, $o{'pg-conn'} ? 'yes' : 'no',
	$o{'no-nic'} ? 'no' : ($IFACE ? "$IFACE/$o{'nic-drop-warn'}" : 'unknown')));
if (!$o{'no-nic'}) {
	if (!$IFACE) {
		logmsg('NIC', "cannot find the interface of the route to $o{peer}; NIC check disabled (use --iface)");
	} elsif (my $n = nic_delta()) {
		$nic_on = 1;
		logmsg('NIC', "watching receive drops of $IFACE (current total $n->{abs})");
	} else {
		logmsg('NIC', "no usable receive drop counter for $IFACE (ethtool -S failed or driver not supported); NIC check disabled");
	}
}
sum_reset();

my ($inc_level, $inc_start, $inc_max, $inc_last_log, $inc_ok_seq, %inc_flows, $inc_reconn, $inc_silence_max) = (0);
my (%inc_base, $inc_nic);   # retrans/dsack baseline per stream and NIC drops since the incident start
my $first = 1;
my $ss_err_logged = 0;

while ($running) {
	my $t0 = time;
	my $fl = collect_flows();
	my ($ping_ok, $ping_rtt) = do_ping();
	my $pg = pg_check();
	my $nic = $nic_on ? nic_delta() : undef;
	# Stop requested during collection: the child commands (ss, ping, psql) may
	# have been killed by the same signal; the sample is unreliable, ignore it.
	last if !$running;
	if (!defined $fl) {
		logmsg('ERROR', "ss command failed ($SS_CMD), sample ignored")
			if !$ss_err_logged++;
		my $w = $o{interval} - (time - $t0);
		sleep($w) if $w > 0;
		next;
	}
	$ss_err_logged = 0;
	my @flows = @$fl;
	my ($level, $why) = evaluate(\@flows, $ping_ok, $ping_rtt, $pg, $nic);

	# Connection changes (closed / new connection = reconnection)
	my %now = map { $_->{key} => 1 } @flows;
	if (!$first) {
		foreach my $k (sort keys %known_flows) {
			next if $now{$k};
			logmsg('STREAM', "connection closed $k");
			delete $prev_retrans{$k}; delete $recvq_hist{$k};
		}
		foreach my $f (@flows) {
			next if $known_flows{$f->{key}};
			logmsg('STREAM', "new connection $f->{side} $f->{key}" . ($f->{proc} ? " ($f->{proc})" : ''));
			$sum{reconnect}++;
			$inc_reconn = 1 if $inc_level;
		}
	} else {
		logmsg('STREAM', "connection $_->{side} $_->{key}" . ($_->{proc} ? " ($_->{proc})" : '')) foreach @flows;
		logmsg('STREAM', "no replication connection to $o{peer}:$o{port}") if !@flows;
	}
	%known_flows = %now;
	$last_nflows = scalar @flows;
	$first = 0;

	# Statistics of the period
	$sum{n}++;
	foreach my $f (@flows) {
		$sum{rtt_n}++; $sum{rtt_sum} += $f->{rtt};
		$sum{rtt_min} = $f->{rtt} if !defined $sum{rtt_min} || $f->{rtt} < $sum{rtt_min};
		$sum{rtt_max} = $f->{rtt} if $f->{rtt} > $sum{rtt_max};
		$sum{retrans} += $f->{retrans_delta} // 0;
		$sum{dsack}   += $f->{dsack_delta} // 0;
		$sum{real}    += $f->{new_real} // 0;
		$sum{silence_max} = $f->{silence} if $f->{silence} > $sum{silence_max};
	}
	if (defined $ping_ok) { $sum{ping_n}++; $sum{ping_lost}++ if !$ping_ok; }
	if ($nic) {
		$sum{nic} += $nic->{total};
		$sum{nicq}{$_} += $nic->{q}{$_} foreach keys %{ $nic->{q} };
		$inc_nic += $nic->{total} if $inc_level;
	}
	$sum{degraded_s} += $o{interval} if $level == 1;
	$sum{cut_s}      += $o{interval} if $level == 2;

	# Incident handling
	my $metrics = metrics_line(\@flows, $ping_ok, $ping_rtt, $pg, $nic);
	if ($level > 0) {
		$inc_ok_seq = 0;
		my $diag = diagnosis($level, \@flows, $ping_ok, $pg, $nic);
		if (!$inc_level) {
			($inc_start, $inc_max, $inc_last_log, $inc_reconn, $inc_silence_max) = ($t0, $level, $t0, 0, 0);
			%inc_base = map { $_->{key} => $_->{win_base} } grep { $_->{win_base} } @flows;
			$inc_nic = $nic ? $nic->{total} : 0;
			$sum{incidents}++;
			logmsg($LEVEL[$level], 'incident START: ' . join('; ', @$why) . ($diag ? " => $diag" : '') . " | $metrics");
			snapshot(\@flows);
		} elsif ($level > $inc_max) {
			# escalation only above the highest level already reached in this incident
			$inc_last_log = $t0;
			logmsg($LEVEL[$level], sprintf('ESCALATION (+%.0fs): ', $t0 - $inc_start) . join('; ', @$why) . ($diag ? " => $diag" : '') . " | $metrics");
			snapshot(\@flows);
		} elsif ($t0 - $inc_start <= $o{'detail-secs'} || $t0 - $inc_last_log >= $o{'repeat-secs'}) {
			$inc_last_log = $t0;
			logmsg($LEVEL[$level], sprintf('ongoing (+%.0fs): ', $t0 - $inc_start) . join('; ', @$why) . ($diag ? " => $diag" : '') . " | $metrics");
		}
		$inc_level = $level;
		$inc_max = $level if $level > $inc_max;
		foreach my $f (@flows) { $inc_silence_max = $f->{silence} if $f->{silence} > $inc_silence_max; }
	} elsif ($inc_level) {
		$inc_ok_seq++;
		if ($inc_ok_seq >= $o{clear}) {
			# real retransmissions since the start of the retransmission window that
			# preceded the incident, for streams still present
			my $lost = 0;
			foreach my $f (@flows) {
				my $b = $inc_base{$f->{key}} or next;
				my $r = ($f->{retrans_tot} - $b->[0]) - ($f->{dsack} - $b->[1]);
				$lost += $r if $r > 0;
			}
			logmsg('END', sprintf('incident closed: duration=%.0fs max_level=%s max_silence=%.1fs reconnection=%s real_retrans=%d%s | %s',
				$t0 - $inc_start, $LEVEL[$inc_max], $inc_silence_max, $inc_reconn ? 'yes' : 'no', $lost,
				$nic_on ? " nic_rx_drops=$inc_nic" : '', $metrics));
			$inc_level = 0;
		}
	}

	sum_line($last_nflows) if time - $sum{start} >= $o{summary};

	my $wait = $o{interval} - (time - $t0);
	sleep($wait) if $wait > 0 && $running;
}

sum_line($last_nflows) if $sum{n} > 0;
logmsg('STOP', 'stop requested');
close($LOG);
exit 0;

#------------------------------------------------------------------------------
sub usage
{
	my ($rc, $msg) = @_;
	print STDERR "ERROR: $msg\n\n" if $msg;
	print <<EOF;
Usage: $0 --peer PEER_IP [options]

Monitor the PostgreSQL replication stream (port $o{port}) to the other node and
the IP path to it; log outages and degradations.

  -p, --peer IP           IP of the other node (mandatory)
  -P, --port N            PostgreSQL port (default: 5432)
  -i, --interval S        sampling interval in s (default: 2)
  -l, --log FILE          log file (default: /var/log/repl_netwatch.log)
      --max-size MB       max size of a log file before rotation (default: 20)
      --keep N            log files kept after rotation (default: 3)
      --summary S         period of the summary lines (default: 3600)
      --silence-warn S    peer silence on the stream -> DEGRADED (default: 12)
      --silence-crit S    peer silence on the stream -> OUTAGE (default: 20)
                          adapt to wal_receiver_status_interval (10 s by default)
      --backoff-warn N    consecutive RTO expirations without ACK -> DEGRADED (default: 2)
      --backoff-crit N    consecutive RTO expirations without ACK -> OUTAGE (default: 3)
      --retrans-warn N    real retransmissions (retrans - DSACK) over the window -> DEGRADED, while
                          new ones keep appearing (default: 20)
      --retrans-window S  sliding window used to count retransmissions (default: 60)
      --rtt-warn MS       ping rtt above which a degradation is reported (default: 5)
      --ping-crit N       consecutive lost pings -> OUTAGE (default: 3)
      --recvq-samples N   Recv-Q > 0 and nothing read by the process for N samples -> stuck process? (default: 3)
      --clear N           consecutive OK samples needed to close an incident (default: 3)
      --detail-secs S     per-sample logging at the start of an incident (default: 120)
      --repeat-secs S     then one line every S seconds (default: 60)
      --pg-conn CONN      enable the PostgreSQL check through psql (e.g. "host=/var/run/postgresql user=probe dbname=postgres")
      --syncrep-warn S    session seen in SyncRep over several samples for S s, or standby
                          write_lsn stalled for S s with WAL pending -> DEGRADED (default: 1)
      --syncrep-crit S    same measure -> OUTAGE (default: 5)   [both options require --pg-conn]
      --no-ping           disable ping
      --iface NAME        NIC to watch for receive drops (default: interface of the route to the peer)
      --nic-drop-warn N   NIC receive drops in one sample -> DEGRADED (default: 50)
      --no-nic            disable the NIC receive drop check
  -f, --foreground        also copy the log to standard output
  -V, --version / -h, --help

Run as root (or postgres) to identify the walsender/walreceiver processes.
The NIC check needs ethtool and a driver exposing receive drop counters
(validated with vmxnet3).
EOF
	exit $rc;
}
