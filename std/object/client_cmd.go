package object

import (
	"fmt"

	enc "github.com/named-data/ndnd/std/encoding"
	"github.com/named-data/ndnd/std/log"
	"github.com/named-data/ndnd/std/ndn"
	spec "github.com/named-data/ndnd/std/ndn/spec_2022"
)

// This whole module will change from the current ugly design.

// (AI GENERATED DESCRIPTION): Attaches a handler that processes incoming command Interests by validating the command data, invoking a user‑supplied callback, and replying with a signed Data packet containing the handler’s response.
func (c *Client) AttachCommandHandler(
	handlerName enc.Name,
	handler func(enc.Name, enc.Wire, func(enc.Wire) error),
) error {
	return c.AttachCommandHandlerExt(handlerName, func(name enc.Name, content enc.Wire, _ enc.Wire, reply func(enc.Wire) error) {
		handler(name, content, reply)
	})
}

// AttachCommandHandlerExt is AttachCommandHandler whose handler also receives
// the complete validated command Data TLV from the Interest parameters.
func (c *Client) AttachCommandHandlerExt(
	handlerName enc.Name,
	handler func(name enc.Name, content enc.Wire, cmd enc.Wire, reply func(enc.Wire) error),
) error {
	return c.engine.AttachHandler(handlerName, func(args ndn.InterestHandlerArgs) {
		param := args.Interest.AppParam()
		if len(param) == 0 {
			log.Debug(c, "Command received without application parameters")
			return
		}

		data, sigCov, err := spec.Spec{}.ReadData(enc.NewWireView(param))
		if err != nil {
			log.Debug(c, "Failed to parse command data", "err", err)
			return
		}
		cmdWire := enc.Wire{firstTLV(param.Join())}

		c.Validate(data, sigCov, func(valid bool, err error) {
			if !valid {
				log.Debug(c, "Command data validation failed", "err", err)
				c.validationRejected(cmdWire)
				return
			}

			cmdName := data.Name()
			handler(cmdName, data.Content(), cmdWire, func(wire enc.Wire) error {
				resName := args.Interest.Name()

				signer := c.SuggestSigner(resName)
				if signer == nil {
					err = fmt.Errorf("no signer found for command: %s", resName)
					log.Error(c, err.Error())
					if c.OnReplyFailed != nil {
						c.OnReplyFailed(cmdWire)
					}
					return err
				}

				dataCfg := ndn.DataConfig{}
				resData, err := spec.Spec{}.MakeData(resName, &dataCfg, wire, signer)
				if err != nil {
					err = fmt.Errorf("failed to make command response data: %w", err)
					log.Error(c, err.Error())
					if c.OnReplyFailed != nil {
						c.OnReplyFailed(cmdWire)
					}
					return err
				}

				return args.Reply(resData.Wire)
			})
		})
	})
}

// (AI GENERATED DESCRIPTION): Detaches the command handler identified by the specified name from the client’s engine.
func (c *Client) DetachCommandHandler(name enc.Name) error {
	return c.engine.DetachHandler(name)
}

// (AI GENERATED DESCRIPTION): Sends a signed command data packet to a specified destination, validates the returned data, and delivers the response content to the provided callback.
func (c *Client) ExpressCommand(dest enc.Name, name enc.Name, cmd enc.Wire, callback func(enc.Wire, error)) {
	c.ExpressCommandExt(dest, name, cmd, nil, callback)
}

// ExpressCommandExt is ExpressCommand that also calls onSubmit once: with the
// full name of the signed command Data after the Interest carrying it is handed
// to the engine, or with an error if that fails.
func (c *Client) ExpressCommandExt(dest enc.Name, name enc.Name, cmd enc.Wire,
	onSubmit func(cmdFullName enc.Name, err error), callback func(enc.Wire, error)) {
	submitted := func(fullName enc.Name, err error) {
		if onSubmit != nil {
			onSubmit(fullName, err)
		}
	}

	signer := c.SuggestSigner(name)
	if signer == nil {
		err := fmt.Errorf("no signer found for command: %s", name)
		submitted(nil, err)
		callback(nil, err)
		return
	}

	dataCfg := ndn.DataConfig{}
	data, err := spec.Spec{}.MakeData(name, &dataCfg, cmd, signer)
	if err != nil {
		err = fmt.Errorf("failed to make command data: %w", err)
		submitted(nil, err)
		callback(nil, err)
		return
	}

	// The pinned ExpressR calls Express exactly once here (no TryStore, no
	// retries), so a per-call engine adaptor observes the real handoff.
	reported := false
	report := func(fullName enc.Name, err error) {
		if !reported {
			reported = true
			submitted(fullName, err)
		}
	}
	eng := &submitEngine{Engine: c.engine, onExpress: func(err error) {
		if err != nil {
			report(nil, err)
		} else {
			report(name.ToFullName(data.Wire), nil)
		}
	}}
	ExpressR(eng, ndn.ExpressRArgs{
		Name: dest,
		Config: &ndn.InterestConfig{
			CanBePrefix: false,
			MustBeFresh: true,
		},
		AppParam: data.Wire,
		Retries:  0,
		Callback: func(args ndn.ExpressCallbackArgs) {
			if !eng.visited {
				// Only reachable synchronously: MakeInterest failed.
				report(nil, fmt.Errorf("command interest not created: %w", args.Error))
			}
			if args.Result != ndn.InterestResultData {
				callback(nil, fmt.Errorf("command failed: %s", args.Result))
				return
			}
			c.Validate(args.Data, args.SigCovered, func(valid bool, err error) {
				if !valid {
					c.validationRejected(args.RawData)
					callback(nil, fmt.Errorf("command data validation failed: %w", err))
					return
				}
				callback(args.Data.Content(), nil)
			})
		},
	})
}

// submitEngine overrides only Express to record its exact return value.
type submitEngine struct {
	ndn.Engine
	visited   bool
	onExpress func(error)
}

func (e *submitEngine) Express(interest *ndn.EncodedInterest, callback ndn.ExpressCallbackFunc) error {
	e.visited = true
	err := e.Engine.Express(interest, callback)
	e.onExpress(err)
	return err
}

// firstTLV returns the first TLV in buf, or buf if it cannot be framed.
func firstTLV(buf []byte) []byte {
	r := enc.NewBufferView(buf)
	if _, err := r.ReadTLNum(); err != nil {
		return buf
	}
	l, err := r.ReadTLNum()
	if err != nil || uint64(l) > uint64(len(buf)-r.Pos()) {
		return buf
	}
	return buf[:r.Pos()+int(l)]
}
