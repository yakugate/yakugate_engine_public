package model

import "strings"

// The transaction type of a sender (customer scope PF-03 and DM-01, Saleem 18 Nov
// 2026): each sender of an account is Transactional or Promotional
// (sender_msg_types, config/0183), and every message carries its sender's
// type from acceptance on. the customer's CDR calls it mask_type.
//
// Stored on records, summaries, queue rows and usage as one letter; the
// config table and the Admin API use the words.
const (
	MsgTransactional = "T"
	MsgPromotional   = "P"

	// The words of sender_msg_types.msg_type and of the API.
	MsgTypeTransactional = "transactional"
	MsgTypePromotional   = "promotional"
)

// MsgTypeLetter is the stored letter of a type word: "P" for promotional (any
// case, surrounding spaces ignored), else "T". A missing or unknown word is
// transactional: a sender with no type is transactional (the ruling of 18 Nov).
func MsgTypeLetter(word string) string {
	if strings.EqualFold(strings.TrimSpace(word), MsgTypePromotional) {
		return MsgPromotional
	}
	return MsgTransactional
}

// MsgTypeOf is the type a stored letter stands for, as a letter: "P" stays
// "P", anything else ("" from an older engine included) is "T".
func MsgTypeOf(letter string) string {
	if letter == MsgPromotional {
		return MsgPromotional
	}
	return MsgTransactional
}

// MsgTypeWord is the word of a stored letter: "promotional" for "P", else
// "transactional".
func MsgTypeWord(letter string) string {
	if letter == MsgPromotional {
		return MsgTypePromotional
	}
	return MsgTypeTransactional
}

// AccountSender is the sender the message was given by its account (the
// client's, or the account's default): a route's rewrite of it is kept in
// Sender and the account's in OrigSender. A rate per short code (config/0186)
// and the transaction type are the account's sender's.
func (m Message) AccountSender() string {
	if m.OrigSender != "" {
		return m.OrigSender
	}
	return m.Sender
}
