import { prepareCatalog } from '../src/catalog.mjs';

const field = field => ({ field });
const schema = (properties, required = Object.keys(properties)) => ({
  type: 'object', properties, required, additionalProperties: false,
});
const text = { type:'string' };
const access = { orders:{} };
const amount = { inputs:{ delta:'integer' }, aggregates:{
  balance:{ monoid:'sum', input:'delta' }, history:{ monoid:'prefix', input:'delta' },
} };
const count = { inputs:{ one:'integer' }, aggregates:{ count:{ monoid:'sum', input:'one' } } };

export const history = ['Invoice', ['invoice'], ['effective']];
export const arrivals = ['Invoice', ['invoice'], ['created']];
export const byOwner = ['Invoice', ['invoice','owner'], ['created']];
export const tenantTotals = ['Invoice', [], ['effective']];

/** A readable line proves participation. Only balance is published. */
export function dimensionsDefinition() {
  return { name:'invoice-dimensions', version:'1', models:{
    Invoice:{ access, schema:schema({}), indexes:[
      { partitionFields:['invoice'], roles:{ invoice:'id' }, orderings:[
        { version:'1', orderFields:['effective'], roles:{ effective:'integer' }, ...amount,
          publication:{ memberModel:'Line', aggregates:['balance'] } },
        { version:'1', orderFields:['created'], roles:{ created:'integer' }, ...count },
      ] },
      { version:'1', partitionFields:byOwner[1], orderFields:byOwner[2],
        roles:{ invoice:'id', owner:'id', created:'integer' }, ...count },
      { version:'1', partitionFields:[], orderFields:['effective'], roles:{ effective:'integer' },
        ...amount, publication:{ tenantResource:true, aggregates:['balance'] } },
    ] },
    Line:{ access, schema:schema({ invoiceId:text, cents:text, posted:text, redacted:schema({ memo:text }) },
      ['invoiceId','cents','posted']),
      references:[{ slot:'invoice', field:'invoiceId', targets:['Invoice'], many:false, onDelete:'reject', permission:'read', reverseSlot:'post' }],
      memberships:[
        { declaringModel:'Invoice', partitionFields:['invoice'], partition:[field('invoiceId')], onMissing:'reject', orderings:[
          { slot:'post', orderFields:['effective'], order:[field('posted')], inputs:{ delta:field('cents') } },
          { slot:'arrive', orderFields:['created'], order:[{ header:'createdAt' }], inputs:{ one:{ constant:'1' } } },
        ] },
        { index:byOwner, slot:'owner', partition:[field('invoiceId'),{ header:'owner' }], onMissing:'reject',
          order:[{ header:'createdAt' }], inputs:{ one:{ constant:'1' } } },
        { index:tenantTotals, slot:'tenant', partition:[], onMissing:'reject', order:[field('posted')], inputs:{ delta:field('cents') } },
      ],
    },
  } };
}
export const dimensionsCatalog = () => prepareCatalog(dimensionsDefinition());
