package wire

import (
	"bytes"
	"encoding/xml"
	"errors"
	"fmt"
	"io"

	"google.golang.org/protobuf/proto"

	w17pb "github.com/wandering-compiler/sdk/go/pb/w17"
)

// Plain XML — a REST operation whose success answer is an XML document with
// no SOAP envelope (an OpenAPI response under application/xml). Its root
// element's content decodes into the response message by the same rules as a
// SOAP response element's: each field by its (w17.egress_field) XML identity,
// the local name, attribute or text content.

// IsXMLResponse reports whether the call's success body is plain XML.
func IsXMLResponse(call *w17pb.EgressCall) bool {
	return call.GetResponseEncoding() == w17pb.EgressEncoding_EGRESS_ENCODING_XML
}

// UnmarshalXML decodes a plain-XML document's root element into out. When the
// call names the root (response_element), another root is refused: the
// upstream answered something the client was not generated from.
func UnmarshalXML(call *w17pb.EgressCall, raw []byte, out proto.Message) error {
	d := xml.NewDecoder(bytes.NewReader(raw))
	for {
		tok, err := d.Token()
		if err != nil {
			if errors.Is(err, io.EOF) {
				return errors.New("xml: the document has no root element")
			}
			return fmt.Errorf("xml: %w", err)
		}
		se, ok := tok.(xml.StartElement)
		if !ok {
			continue // the declaration, a comment, a processing instruction
		}
		if want := call.GetResponseElement(); want != "" && se.Name.Local != want {
			return fmt.Errorf("xml: the root element is %q, the client expects %q", se.Name.Local, want)
		}
		return decodeInto(d, se, out.ProtoReflect())
	}
}

// xmlName is a field's XML local name: xml_name when the client states one
// apart from the JSON key, else name.
func xmlName(o *w17pb.EgressField) string {
	if n := o.GetXmlName(); n != "" {
		return n
	}
	return o.GetName()
}
