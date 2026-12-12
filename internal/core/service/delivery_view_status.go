package service

import "github.com/piratecash/corsa/internal/core/domain"

// viewStatusStep is how a receipt's status relates to the status a message
// shows: whether applying it moves the message forward, leaves it where it
// is (only the timestamp may improve), or is refused.
type viewStatusStep uint8

const (
	viewStatusRefused viewStatusStep = iota + 1
	viewStatusSamePlace
	viewStatusAdvances
)

var viewStatusStepNames = map[viewStatusStep]string{
	viewStatusRefused:   "refused",
	viewStatusSamePlace: "same_place",
	viewStatusAdvances:  "advances",
}

func (s viewStatusStep) String() string {
	if name, ok := viewStatusStepNames[s]; ok {
		return name
	}
	return "unknown"
}

// viewStatusPlace groups the statuses the view can show.
type viewStatusPlace uint8

const (
	// viewStatusBeforeWire — no persisted status yet (""), or a status the
	// node's pending queue reports for a message no sink has confirmed. All
	// of them stand where sent stands: any receipt is news.
	viewStatusBeforeWire viewStatusPlace = iota + 1
	// viewStatusPersisted — a status the chatlog stores; how it moves is
	// the delivery transition table's answer.
	viewStatusPersisted
)

// viewStatusPlaces lists every status the view knows. A status missing here
// — one written by a newer build, or garbage — is placed nowhere: it is
// neither overwritten by a receipt nor written over anything.
var viewStatusPlaces = map[string]viewStatusPlace{
	"":                                       viewStatusBeforeWire,
	MessageStatusQueued:                      viewStatusBeforeWire,
	"retrying":                               viewStatusBeforeWire,
	"failed":                                 viewStatusBeforeWire,
	"expired":                                viewStatusBeforeWire,
	string(domain.DeliveryStatusSent):        viewStatusPersisted,
	string(domain.DeliveryStatusDelivered):   viewStatusPersisted,
	string(domain.DeliveryStatusSeen):        viewStatusPersisted,
	string(domain.DeliveryStatusAwaitingKey): viewStatusPersisted,
	string(domain.DeliveryStatusUndeliverable): viewStatusPersisted,
}

// receiptViewStep answers whether a receipt carrying status to moves a
// message the view shows as from. It is the transition table seen through
// the view: a receipt moves sent → delivered → seen and nothing else, so a
// pending (awaiting_key) or terminal (undeliverable) message is never moved
// by one, and neither status is ever set by one — each has its own path.
func receiptViewStep(from, to string) viewStatusStep {
	if from == to {
		return viewStatusSamePlace
	}
	fromPlace, fromKnown := viewStatusPlaces[from]
	toPlace, toKnown := viewStatusPlaces[to]
	switch {
	case !fromKnown || !toKnown:
		return viewStatusRefused
	case toPlace == viewStatusBeforeWire && fromPlace == viewStatusBeforeWire:
		return viewStatusSamePlace
	case toPlace == viewStatusBeforeWire:
		return viewStatusRefused
	case fromPlace == viewStatusBeforeWire && to == string(domain.DeliveryStatusSent):
		return viewStatusAdvances
	case fromPlace == viewStatusBeforeWire:
		from = string(domain.DeliveryStatusSent)
	}
	if domain.DeliveryTransitionAllowed(
		domain.DeliveryStateOf(domain.DeliveryStatus(from)),
		domain.DeliveryStateOf(domain.DeliveryStatus(to)),
		domain.DeliveryOpReceipt) {
		return viewStatusAdvances
	}
	return viewStatusRefused
}
