package cmd

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/singnet/snet-daemon/v6/config"
	"github.com/singnet/snet-daemon/v6/etcddb"
	"github.com/singnet/snet-daemon/v6/freecall"
	"github.com/singnet/snet-daemon/v6/storage"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/metadata"
)

// Two daemons share etcd, and a user has one free call left. The first daemon
// loses the lock while it is working, so the second one can acquire it.
func TestFreeCallQuotaIsSharedByDaemons(t *testing.T) {
	endpoint := shutdownEtcd(t)
	backend, entered, unblock := shutdownBackend(t, "success")
	components := shutdownEtcdComponents(t, backend, endpoint, t.Name())
	otherClient, err := etcddb.NewEtcdClientFromVip(config.Vip(), components.OrganizationMetaData())
	require.NoError(t, err)
	other := &Components{serviceMetadata: components.serviceMetadata, organizationMetaData: components.organizationMetaData,
		blockchain: components.blockchain, etcdClient: otherClient,
		atomicStorage: storage.NewPrefixedAtomicStorage(otherClient, t.Name())}
	t.Cleanup(other.Close)
	var addresses [2]string
	for i, daemonComponents := range []*Components{components, other} {
		d, err := newDaemon(daemonComponents)
		require.NoError(t, err)
		d.start()
		t.Cleanup(func() { unblock(); d.stop() })
		addresses[i] = d.lis.Addr().String()
	}
	ctx, cancel := context.WithTimeout(t.Context(), 9*time.Second)
	defer cancel()
	call := freeCallContext(t, ctx, components)
	md, _ := metadata.FromOutgoingContext(call)
	user := common.HexToAddress(md.Get("snet-free-call-user-address")[0])
	config.Vip().Set(config.FreeCallsPerAddress, map[string]any{user.Hex(): 1})

	first := make(chan error, 1)
	client := shutdownClient(t, addresses[0])
	go func() { first <- shutdownCall(call, client) }()
	waitShutdown(t, entered, "the first free call")
	key, err := components.FreeCallUserService().UserKey(&freecall.Payment{
		Address: user.Hex(), UserID: freeCallTestUser,
		OrganizationId: config.GetString(config.OrganizationId), ServiceId: config.GetString(config.ServiceId),
	})
	require.NoError(t, err)
	// The reservation expires 5 minutes after the deadline of the caller.
	reservation, _, err := components.AtomicStorage().Get("/free-call-user/reservations/" + key.String())
	require.NoError(t, err)
	_, value, _ := strings.Cut(reservation, ":")
	expiry, err := strconv.ParseInt(value, 10, 64)
	require.NoError(t, err)
	deadline, _ := ctx.Deadline()
	require.WithinDuration(t, deadline.Add(5*time.Minute), time.Unix(expiry, 0), 3*time.Second)
	require.True(t, holdsPaymentLock(t, components))
	require.NoError(t, components.FreeCallLockerStorage().Delete(key.String()))
	require.False(t, holdsPaymentLock(t, components))

	second := shutdownClient(t, addresses[1])
	require.ErrorContains(t, shutdownCall(call, second), "free call limit has been exceeded")
	unblock()
	require.NoError(t, <-first)
	require.ErrorContains(t, shutdownCall(call, second), "free call limit has been exceeded")
	require.Equal(t, 1, freeCallsMade(t, components))
}

// A call that finishes moves from the reservations to the usage in etcd. Whoever reads
// both at that moment must find it exactly once.
func TestFreeCallUsageIsReadConsistentlyFromEtcd(t *testing.T) {
	components := shutdownEtcdComponents(t, "127.0.0.1:1", shutdownEtcd(t), t.Name())
	t.Cleanup(components.Close)
	users, key := components.FreeCallUserStorage(), &freecall.UserKey{Address: "0x1234"}
	const calls = 200
	for i := range calls {
		_, _, err := users.Reserve(key, fmt.Sprint(i), calls)
		require.NoError(t, err)
	}
	finished := make(chan error, 1)
	go func() {
		for i := range calls {
			if _, err := users.CompleteCall(key, fmt.Sprint(i), &freecall.UserData{}, false); err != nil {
				finished <- err
				return
			}
		}
		finished <- nil
	}()
	for {
		user, reserved, err := users.Usage(key)
		require.NoError(t, err)
		made := 0
		if user != nil {
			made = user.FreeCallsMade
		}
		require.Equal(t, calls, made+reserved)
		if made == calls {
			require.NoError(t, <-finished)
			return
		}
		select {
		case err := <-finished:
			require.NoError(t, err)
			finished <- nil
		default:
		}
	}
}

type testRecoverySubject int

func (s testRecoverySubject) String() string { return fmt.Sprint(int(s)) }

// etcd accepts connections but never answers, so every attempt takes the whole
// request timeout.
func TestShutdownDuringStorageOutageIsBounded(t *testing.T) {
	listener := testListener(t)
	components := shutdownEtcdComponents(t, "127.0.0.1:1", "http://"+listener.Addr().String(), t.Name())
	for i := range 100 {
		components.StorageRecovery().Retry(testRecoverySubject(i), func() error {
			_, err := components.LockerStorage().CompareAndSwap(fmt.Sprint(i), "locked:token", "unlocked")
			return err
		})
	}
	time.Sleep(time.Second)
	started := time.Now()
	components.Close()
	require.Less(t, time.Since(started), 8*time.Second)
}
