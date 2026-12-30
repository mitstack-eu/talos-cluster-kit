package main

import (
	"context"
	"errors"
	"net/url"
	"strings"

	"github.com/openbao/openbao/sdk/v2/framework"
	"github.com/openbao/openbao/sdk/v2/logical"
)

const accountKey = "config"

// harborAccount makes the robots, and is stored under the names every release of the engine reads.
type harborAccount struct {
	URL      string `json:"url"`
	Username string `json:"username"`
	Password string `json:"password"`
}

func (b *backend) configPath() *framework.Path {
	return &framework.Path{
		Pattern: "config",
		Fields: map[string]*framework.FieldSchema{
			"url":      {Type: framework.TypeString, Description: "Harbor's address, a scheme and a host with nothing after them."},
			"username": {Type: framework.TypeString, Description: "The Harbor account that creates and deletes robots."},
			"password": {Type: framework.TypeString, Description: "The account's password. A write that names none keeps the one held."},
		},
		Operations: map[logical.Operation]framework.OperationHandler{
			logical.ReadOperation:   &framework.PathOperation{Callback: b.readConfig},
			logical.UpdateOperation: &framework.PathOperation{Callback: b.writeConfig},
		},
		HelpSynopsis:    "The Harbor account the engine makes robots with.",
		HelpDescription: "A write is checked against Harbor first, and stores nothing unless Harbor takes the account.",
	}
}

func (b *backend) readConfig(ctx context.Context, request *logical.Request, _ *framework.FieldData) (*logical.Response, error) {
	held, err := load[harborAccount](ctx, request.Storage, accountKey)
	if held == nil || err != nil {
		return nil, err
	}
	return &logical.Response{Data: map[string]any{"url": held.URL, "username": held.Username}}, nil
}

func (b *backend) writeConfig(ctx context.Context, request *logical.Request, data *framework.FieldData) (*logical.Response, error) {
	held, err := load[harborAccount](ctx, request.Storage, accountKey)
	if err != nil {
		return nil, err
	}
	changed, err := changedAccount(held, data)
	if err != nil {
		return logical.ErrorResponse(err.Error()), nil
	}
	if err := b.harbor.check(ctx, changed); err != nil {
		var answered *harborError
		if errors.As(err, &answered) && answered.refusesAccount() {
			return logical.ErrorResponse("Harbor does not take the account: %s", err), nil
		}
		return nil, err
	}
	return nil, save(ctx, request.Storage, accountKey, changed)
}

// changedAccount is held with the fields data names in place of its own.
func changedAccount(held *harborAccount, data *framework.FieldData) (harborAccount, error) {
	var changed harborAccount
	if held != nil {
		changed = *held
	}
	if address, ok := data.GetOk("url"); ok {
		changed.URL = strings.TrimSuffix(address.(string), "/")
	}
	if username, ok := data.GetOk("username"); ok {
		changed.Username = username.(string)
	}
	password, renewed := data.GetOk("password")
	if renewed {
		changed.Password = password.(string)
	}
	switch {
	case changed.URL == "" || changed.Username == "" || changed.Password == "":
		return harborAccount{}, errors.New("the account needs a url, a username and a password")
	case held != nil && changed.URL != held.URL && !renewed:
		return harborAccount{}, errors.New("another url needs the password too, since the one held was given for the earlier address")
	}
	return changed, checkAddress(changed.URL)
}

func checkAddress(address string) error {
	parsed, err := url.Parse(address)
	// The parse error is left out, since it repeats the address, which may hold a password.
	if err != nil || parsed.Host == "" || (parsed.Scheme != "http" && parsed.Scheme != "https") || address != parsed.Scheme+"://"+parsed.Host {
		return errors.New("the url must be http:// or https:// and a host, with nothing after it")
	}
	return nil
}
