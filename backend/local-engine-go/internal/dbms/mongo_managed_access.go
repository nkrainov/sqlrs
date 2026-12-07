package dbms

import (
	"context"
	"errors"
	"net"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/sqlrs/engine-local/internal/managedidentity"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
)

var ErrManagedMongoAccessUnavailable = errors.New("managed MongoDB access verification failed")

const mongoAuthenticationFailedCode = int32(18)

type ManagedMongoConnection struct {
	Binding  managedidentity.RuntimeBinding `json:"-"`
	Host     string                         `json:"-"`
	Port     uint16                         `json:"-"`
	Password string                         `json:"-"`
}

func (ManagedMongoConnection) String() string   { return "[managed MongoDB connection]" }
func (ManagedMongoConnection) GoString() string { return "[managed MongoDB connection]" }

type ManagedMongoAccessProof struct {
	Binding managedidentity.RuntimeBinding
}

func VerifyManagedAccessMongo(ctx context.Context, request ManagedMongoConnection) (ManagedMongoAccessProof, error) {
	if err := ctx.Err(); err != nil {
		return ManagedMongoAccessProof{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	if _, err := managedMongoCredential(request, os.Environ()); err != nil {
		return ManagedMongoAccessProof{}, ErrManagedMongoAccessUnavailable
	}
	status, err := mongoConnectionStatus(ctx, request)
	if err != nil {
		return ManagedMongoAccessProof{}, managedMongoAccessError(ctx)
	}
	if !mongoIdentityEvidence(status, request.Binding.Username) {
		return ManagedMongoAccessProof{}, ErrManagedMongoAccessUnavailable
	}
	for _, password := range []string{wrongManagedPassword(request.Password)} {
		negative := request
		negative.Password = password
		if err := verifyMongoRejectedCredential(ctx, negative); err != nil {
			return ManagedMongoAccessProof{}, err
		}
	}
	if err := verifyMongoAnonymousRejected(ctx, request); err != nil {
		return ManagedMongoAccessProof{}, err
	}
	if err := ctx.Err(); err != nil {
		return ManagedMongoAccessProof{}, err
	}
	return ManagedMongoAccessProof{Binding: request.Binding}, nil
}

func EnsureManagedPasswordMongo(ctx context.Context, previous ManagedMongoConnection, password string) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	next := previous
	next.Password = password
	if _, err := managedMongoCredential(next, os.Environ()); err != nil {
		return ErrManagedMongoAccessUnavailable
	}
	if _, err := VerifyManagedAccessMongo(ctx, next); err == nil {
		return nil
	}
	if _, err := VerifyManagedAccessMongo(ctx, previous); err != nil {
		return err
	}
	client, err := mongoConnect(ctx, previous)
	if err != nil {
		return managedMongoAccessError(ctx)
	}
	defer closeMongoClient(client)
	command := bson.D{
		{Key: "updateUser", Value: previous.Binding.Username},
		{Key: "pwd", Value: password},
	}
	if err := client.Database("admin").RunCommand(ctx, command).Err(); err != nil {
		return managedMongoAccessError(ctx)
	}
	_, err = VerifyManagedAccessMongo(ctx, next)
	return err
}

func managedMongoCredential(request ManagedMongoConnection, environment []string) (*options.Credential, error) {
	address := net.ParseIP(request.Host)
	if request.Binding.Validate() != nil || address == nil || !managedEndpointAllowed(request.Host, environment) ||
		request.Port == 0 || len(request.Password) != 64 || strings.Trim(request.Password, "0123456789abcdef") != "" ||
		request.Binding.EngineKind != managedidentity.EngineMongo ||
		!managedidentity.ValidManagedUsername(request.Binding.Username) {
		return nil, ErrManagedMongoAccessUnavailable
	}
	for _, entry := range environment {
		upper := strings.ToUpper(entry)
		if strings.HasPrefix(entry, "MONGO") || strings.HasPrefix(upper, "SQLRS_URI") || strings.HasPrefix(upper, "SQLRS_PASS") {
			return nil, ErrManagedMongoAccessUnavailable
		}
	}
	return &options.Credential{
		AuthMechanism: "SCRAM-SHA-256",
		AuthSource:    "admin",
		Username:      request.Binding.Username,
		Password:      request.Password,
		PasswordSet:   true,
	}, nil
}

func mongoHost(request ManagedMongoConnection) string {
	return net.JoinHostPort(request.Host, strconv.Itoa(int(request.Port)))
}

func mongoConnect(ctx context.Context, request ManagedMongoConnection) (*mongo.Client, error) {
	credential, err := managedMongoCredential(request, nil)
	if err != nil {
		return nil, err
	}
	client, err := mongo.Connect(
		options.Client().
			ApplyURI("mongodb://127.0.0.1:27017/?authSource=admin").
			SetHosts([]string{mongoHost(request)}).
			SetAuth(*credential).
			SetConnectTimeout(3 * time.Second).
			SetServerSelectionTimeout(3 * time.Second),
	)
	if err != nil {
		return nil, err
	}
	pingCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := client.Ping(pingCtx, readpref.Primary()); err != nil {
		_ = client.Disconnect(context.Background())
		return nil, err
	}
	return client, nil
}

func mongoConnectionStatus(ctx context.Context, request ManagedMongoConnection) (bson.Raw, error) {
	client, err := mongoConnect(ctx, request)
	if err != nil {
		return nil, err
	}
	defer closeMongoClient(client)
	return client.Database("admin").RunCommand(ctx, bson.D{{Key: "connectionStatus", Value: 1}}).Raw()
}

func closeMongoClient(client *mongo.Client) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_ = client.Disconnect(ctx)
}

func mongoIdentityEvidence(status bson.Raw, username string) bool {
	var view struct {
		AuthInfo struct {
			AuthenticatedUsers []struct {
				User string `bson:"user"`
			} `bson:"authenticatedUsers"`
			AuthenticatedUserRoles []struct {
				Role string `bson:"role"`
				DB   string `bson:"db"`
			} `bson:"authenticatedUserRoles"`
		} `bson:"authInfo"`
	}
	if err := bson.Unmarshal(status, &view); err != nil {
		return false
	}
	if len(view.AuthInfo.AuthenticatedUsers) != 1 || view.AuthInfo.AuthenticatedUsers[0].User != username {
		return false
	}
	for _, role := range view.AuthInfo.AuthenticatedUserRoles {
		if role.Role == "root" {
			return true
		}
	}
	return false
}

func verifyMongoRejectedCredential(ctx context.Context, request ManagedMongoConnection) error {
	client, err := mongoConnect(ctx, request)
	if err == nil {
		cmdCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		cmdErr := client.Database("admin").RunCommand(cmdCtx, bson.D{{Key: "listDatabases", Value: 1}}).Err()
		_ = client.Disconnect(cmdCtx)
		cancel()
		if cmdErr == nil {
			closeMongoClient(client)
			return ErrManagedMongoAccessUnavailable
		}
		var rejected mongo.CommandError
		if !errors.As(cmdErr, &rejected) || rejected.Code != mongoAuthenticationFailedCode && rejected.Code != 13 {
			closeMongoClient(client)
			return managedMongoAccessError(ctx)
		}
		closeMongoClient(client)
		return ctx.Err()
	}
	var commandError mongo.CommandError
	if !errors.As(err, &commandError) || commandError.Code != mongoAuthenticationFailedCode || commandError.Name != "AuthenticationFailed" {
		return managedMongoAccessError(ctx)
	}
	return ctx.Err()
}

func verifyMongoAnonymousRejected(ctx context.Context, request ManagedMongoConnection) error {
	client, err := mongo.Connect(
		options.Client().
			ApplyURI("mongodb://127.0.0.1:27017/?authSource=admin").
			SetHosts([]string{mongoHost(request)}).
			SetConnectTimeout(3 * time.Second).
			SetServerSelectionTimeout(3 * time.Second),
	)
	if err != nil {
		return managedMongoAccessError(ctx)
	}
	cmdCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	cmdErr := client.Database("admin").RunCommand(cmdCtx, bson.D{{Key: "listDatabases", Value: 1}}).Err()
	_ = client.Disconnect(cmdCtx)
	cancel()
	if cmdErr == nil {
		return ErrManagedMongoAccessUnavailable
	}
	var commandError mongo.CommandError
	if !errors.As(cmdErr, &commandError) {
		return managedMongoAccessError(ctx)
	}
	switch commandError.Code {
	case 13, mongoAuthenticationFailedCode: // Unauthorized, AuthenticationFailed
		return ctx.Err()
	default:
		return managedMongoAccessError(ctx)
	}
}

func managedMongoAccessError(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return ErrManagedMongoAccessUnavailable
}
